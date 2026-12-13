"""CTE-pivot fold: multiply-referenced UNION-ALL grouped CTE (spec 19 §5
entry 3).

The fold rewrites each reference's discriminator quals into FILTERed
aggregate clones over the coarsened GROUP BY, so the references must
return exactly the rows the un-rewritten self-join returns — including
empty-subset handling: a group with no rows in a reference's year yields
a NULL clone, which only survives equivalence because every redirected
column is consumed by a strict comparison. Gate A/B: lakehouse.cte_pivot
off vs on, plus a DEBUG1 receipt assert so a silent decline cannot pass
the fixture (the B1/verification lesson).

Planner-generic by construction: the rewrite is a parse-tree transform,
so the fixture runs on plain SQL tables and needs no iceberg/trino.
"""

import os
import subprocess
import sys

from publication_fixture import sql

PSQL = [os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1"]


def psql_both(db, statements):
    """Run statements, returning (stdout, stderr) for DEBUG-receipt asserts."""
    result = subprocess.run(PSQL + ["-d", db], input=statements,
                            capture_output=True, text=True, timeout=35,
                            env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout, result.stderr


SETUP = """
CREATE TABLE sales_a (cust int, yr int, amt float8);
CREATE TABLE sales_b (cust int, yr int, amt float8);
-- cust 1: present in both branches and both years
-- cust 2: only 2001 in branch a  -> t2 (2002) subset empty -> NULL clone
-- cust 3: zero 2002 amount       -> strict guard must drop it
-- cust 4: only branch a          -> no t2 row at all
-- cust 5: only branch b          -> no t1 row at all
INSERT INTO sales_a VALUES (1,2001,10),(1,2002,20),(2,2001,30),
                           (3,2002,0),(4,2001,5),(4,2002,7);
INSERT INTO sales_b VALUES (1,2001,100),(1,2002,200),(3,2002,0),(5,2002,9);
"""

# q4 family: UNION ALL of two grouped SELECTs, referenced twice with
# per-reference discriminator quals (sale_type const, yr const incl. the
# `2002 + 0` non-folded form), strict guards, and a CASE ratio qual.
QUERY = """
WITH year_total AS (
    SELECT cust, yr, sum(amt) ytotal, 'a'::text sale_type
    FROM sales_a GROUP BY cust, yr
    UNION ALL
    SELECT cust, yr, sum(amt) ytotal, 'b'::text sale_type
    FROM sales_b GROUP BY cust, yr)
SELECT t1.cust, t1.ytotal, t2.ytotal
FROM year_total t1, year_total t2
WHERE t1.cust = t2.cust
  AND t1.sale_type = 'a' AND t2.sale_type = 'b'
  AND t1.yr = 2001 AND t2.yr = 2002 + 0
  AND t1.ytotal > 0 AND t2.ytotal > 0
  AND CASE WHEN t2.ytotal > 0 THEN t2.ytotal / t1.ytotal ELSE NULL END > 0
ORDER BY t1.cust;
"""

# exact oracle: only cust 1 has a (a,2001) x (b,2002) pair with both sums > 0
ORACLE = "1|10|200"


def check_grouping_boundaries(db):
    """Compare the full result and observable side effects with the stock plan."""
    sql(db, """
        CREATE TABLE pivot_input (k int, d int, v int);
        INSERT INTO pivot_input VALUES (1,3,30),(1,1,10),(1,2,20);
        CREATE TABLE pivot_ties (k int,d int,v numeric);
        INSERT INTO pivot_ties SELECT x,1,3 FROM generate_series(1,3) x;
        INSERT INTO pivot_ties SELECT x,2,1.0 FROM generate_series(1,3) x;
        INSERT INTO pivot_ties SELECT x,2,1.0000000000000000000000000000 FROM generate_series(1,3) x;
        INSERT INTO pivot_ties SELECT x,3,1.0 FROM generate_series(1,3) x;
        CREATE TABLE pivot_scale (k numeric, d int, v int);
        INSERT INTO pivot_scale VALUES (1.0,1,10),(1.00,2,20);
        CREATE TABLE pivot_large (k int, d int, v float8);
        INSERT INTO pivot_large VALUES (1,1,1e308),(1,2,1e308);
        CREATE TABLE pivot_local (k timestamp, d int, v int);
        INSERT INTO pivot_local VALUES ('2024-03-10 02:30',1,10),
                                       ('2024-03-10 03:30',1,15);
        CREATE TABLE pivot_zone (k timestamptz, d int, v int);
        INSERT INTO pivot_zone VALUES ('2024-03-10 03:30-05',2,20);
        CREATE TABLE pivot_dst (k int, d timestamp, v int);
        INSERT INTO pivot_dst SELECT 1, k, v FROM pivot_local;
        INSERT INTO pivot_dst VALUES (1, '2024-03-11 03:30',20);
        CREATE TABLE pivot_c (k text COLLATE "C", d int, v int);
        CREATE TABLE pivot_posix (k text COLLATE "POSIX", d int, v int);
        INSERT INTO pivot_c VALUES ('a',1,10);
        INSERT INTO pivot_posix VALUES ('a',2,20);
        CREATE TABLE pivot_join (x int);
        INSERT INTO pivot_join VALUES (1),(2);
        CREATE TABLE pivot_round (k int, d int, v int);
        INSERT INTO pivot_round VALUES (1,1,16777217),(1,2,20),(1,3,30);
        CREATE TABLE pivot_sparse (k int, d int, v int);
        INSERT INTO pivot_sparse VALUES (1,1,10),(1,2,20),(2,2,30);
        CREATE SEQUENCE pivot_ctr;
        CREATE TYPE pivot_tag AS ENUM ('A','B');
        CREATE FUNCTION pivot_tag_eq(pivot_tag,pivot_tag) RETURNS boolean
          VOLATILE STRICT LANGUAGE plpgsql AS
        $$ BEGIN PERFORM nextval('pivot_ctr'); RETURN $1::text = $2::text; END $$;
        CREATE FUNCTION pivot_tag_cmp(pivot_tag,pivot_tag) RETURNS integer
          IMMUTABLE STRICT LANGUAGE SQL AS 'SELECT bttextcmp($1::text,$2::text)';
        CREATE OPERATOR === (PROCEDURE=pivot_tag_eq,LEFTARG=pivot_tag,RIGHTARG=pivot_tag);
        CREATE OPERATOR CLASS pivot_tag_ops DEFAULT FOR TYPE pivot_tag USING btree AS
          OPERATOR 3 ===, FUNCTION 1 pivot_tag_cmp(pivot_tag,pivot_tag);
        CREATE TYPE pivot_key AS ENUM ('one','sequence');
        CREATE TABLE pivot_enum (k pivot_key, d int, v int);
        INSERT INTO pivot_enum VALUES ('one',1,10),('one',2,20);
        CREATE FUNCTION pivot_json(pivot_key) RETURNS json VOLATILE LANGUAGE plpgsql AS
        $$ BEGIN RETURN (nextval('pivot_ctr') < 3)::int::text::json; END $$;
        CREATE CAST (pivot_key AS json) WITH FUNCTION pivot_json(pivot_key);
        CREATE FUNCTION pivot_string(pivot_key) RETURNS text VOLATILE LANGUAGE plpgsql AS
        $$ BEGIN
          IF $1='sequence' THEN RETURN nextval('pivot_ctr')::text; END IF;
          RETURN (nextval('pivot_ctr') < 3)::int::text;
        END $$;
        CREATE CAST (pivot_key AS text) WITH FUNCTION pivot_string(pivot_key);
        CREATE TABLE pivot_gen (k int,n int,v int,d int GENERATED ALWAYS AS (10/n) VIRTUAL);
        INSERT INTO pivot_gen VALUES (1,10,10),(1,5,20),(2,0,40);
        CREATE TABLE pivot_dim (id int);
        INSERT INTO pivot_dim VALUES (1);
        CREATE TABLE pivot_sort (k int,d int,v int);
        INSERT INTO pivot_sort SELECT k,d,k*10+d FROM generate_series(1,50) k,
                                                       generate_series(1,3) d;
        CREATE FUNCTION pivot_lt(int,int) RETURNS boolean VOLATILE STRICT
          LANGUAGE SQL AS 'SELECT $1 < $2';
        CREATE OPERATOR @< (PROCEDURE=pivot_lt,LEFTARG=int,RIGHTARG=int);
        CREATE FUNCTION pivot_cmp(int,int) RETURNS int VOLATILE STRICT LANGUAGE plpgsql AS
        $$ BEGIN PERFORM nextval('pivot_ctr'); RETURN btint4cmp($1,$2); END $$;
        CREATE OPERATOR CLASS pivot_sort_ops FOR TYPE int USING btree AS
          OPERATOR 1 @<, OPERATOR 3 =, FUNCTION 1 pivot_cmp(int,int);
        CREATE TABLE pivot_ci (k varchar COLLATE "C",d int,v int);
        INSERT INTO pivot_ci VALUES ('APPLE',1,10),('apple',2,20);
        CREATE FUNCTION pivot_ci_cmp(varchar,varchar) RETURNS int IMMUTABLE STRICT
          LANGUAGE SQL AS 'SELECT bttextcmp(lower($1),lower($2))';
        CREATE FUNCTION pivot_ci_eq(varchar,varchar) RETURNS boolean IMMUTABLE STRICT
          LANGUAGE SQL AS 'SELECT pivot_ci_cmp($1,$2)=0';
        CREATE FUNCTION pivot_ci_lt(varchar,varchar) RETURNS boolean IMMUTABLE STRICT
          LANGUAGE SQL AS 'SELECT pivot_ci_cmp($1,$2)<0';
        CREATE OPERATOR === (PROCEDURE=pivot_ci_eq,LEFTARG=varchar,RIGHTARG=varchar);
        CREATE OPERATOR <<< (PROCEDURE=pivot_ci_lt,LEFTARG=varchar,RIGHTARG=varchar);
        CREATE OPERATOR CLASS pivot_ci_ops DEFAULT FOR TYPE varchar USING btree AS
          OPERATOR 1 <<<, OPERATOR 3 ===, FUNCTION 1 pivot_ci_cmp(varchar,varchar);
        CREATE TABLE pivot_flags (k int,flag pivot_key);
        INSERT INTO pivot_flags SELECT k,'sequence' FROM generate_series(1,40) k;
        CREATE TABLE pivot_sales (k int,d int,v int,txt text);
        INSERT INTO pivot_sales VALUES (1,1,10,'1'),(1,2,20,'1'),(2,1,11,'2'),(2,2,21,'2'),
                                       (3,1,12,'3'),(3,2,22,'3'),(4,1,13,'4');
        CREATE TABLE pivot_hidden AS SELECT *, 'one'::pivot_key AS tag FROM pivot_input;
        CREATE TABLE pivot_parent (k int PRIMARY KEY,d int,v int);
        CREATE TABLE pivot_child () INHERITS (pivot_parent);
        INSERT INTO pivot_parent VALUES (1,1,10);
        INSERT INTO pivot_child VALUES (1,2,20);
        CREATE TABLE pivot_text (k int,d text,v int);
        INSERT INTO pivot_text VALUES (1,'1',10),(1,'2',20),(2,'1',3),(2,'2',2),(2,'3',1);
        CREATE DOMAIN pivot_domain AS integer CHECK (nextval('pivot_ctr')>0);
        CREATE TABLE pivot_plain (k text,d int,v int);
        ALTER TABLE pivot_plain ALTER COLUMN k SET STORAGE PLAIN;
        CREATE TABLE pivot_compressed (k text,d int,v int);
        INSERT INTO pivot_plain VALUES (repeat('e',3000),1,8);
        INSERT INTO pivot_compressed VALUES (repeat('e',3000),2,10);
        CREATE FUNCTION pivot_cast(money) RETURNS float8 LANGUAGE SQL IMMUTABLE
          AS 'SELECT coalesce($1::numeric::float8,99)';
        CREATE CAST (money AS float8) WITH FUNCTION pivot_cast(money) AS IMPLICIT;
        CREATE TABLE pivot_cash (k int,d int,v money);
        CREATE TABLE pivot_float (k int,d int,v float8);
        INSERT INTO pivot_cash VALUES (1,1,1),(2,2,2);
        INSERT INTO pivot_float VALUES (1,2,3),(2,2,4);
        CREATE TABLE pivot_amounts (k int,d int,v money,w interval);
        INSERT INTO pivot_amounts SELECT k,d,
          (CASE WHEN d=2 THEN 1 ELSE sign*80000000000000000 END)::money,
          make_interval(days => CASE WHEN d=2 THEN 1 ELSE sign*2000000000 END)
        FROM (VALUES (1,2,1),(1,1,1),(2,2,1),(2,2,1),(1,2,1),(1,2,1),
                     (1,2,1),(1,1,1),(2,2,1),(2,2,1),(1,1,-1),(2,2,1)) r(k,d,sign);
        CREATE TABLE pivot_ratio (k int,d int,v float8,w float8);
        INSERT INTO pivot_ratio VALUES (1,1,8,16),(1,2,1,1),(2,1,1e-100,1e308);
        CREATE FUNCTION pivot_default(x int DEFAULT nextval('pivot_ctr')::int)
            RETURNS int IMMUTABLE LANGUAGE SQL AS 'SELECT x';
        CREATE FUNCTION pivot_step(int, int) RETURNS int LANGUAGE plpgsql VOLATILE AS
        $$ BEGIN PERFORM nextval('pivot_ctr'); RETURN coalesce($1,0)+$2; END $$;
        CREATE AGGREGATE pivot_sum(int) (sfunc=pivot_step, stype=int);
    """)
    def single(source, agg="sum", predicate="a.d=1 AND b.d=2"):
        return f"""
            WITH t AS (SELECT k,d,{agg}(v) s FROM {source} GROUP BY k,d)
            SELECT a.k,b.k,a.s,b.s FROM t a,t b
            WHERE a.k=b.k AND {predicate} AND a.s>0 AND b.s>0;
        """

    def union(left, right, prefix="", join="a.k=b.k"):
        return f"""
            WITH {prefix} t AS (
                SELECT k,d,sum(v) s,'a'::text st FROM {left} GROUP BY k,d
                UNION ALL
                SELECT k,d,sum(v) s,'b'::text st FROM {right} GROUP BY k,d)
            SELECT a.s,b.s FROM t a,t b WHERE {join}
              AND a.st='a' AND b.st='b' AND a.d=1 AND b.d=2 AND a.s>0 AND b.s>0;
        """

    cases = {
        "prior CTE": union("prior", "pivot_input",
                           "prior AS MATERIALIZED (SELECT * FROM pivot_input),"),
        "lossy union key": union("pivot_local", "pivot_zone"),
        "indeterminate collation": union("pivot_c", "pivot_posix",
                                         join='a.k COLLATE "C"=b.k'),
        "cross-type discriminator": single("pivot_dst", predicate="""
            a.d=timestamptz '2024-03-10 03:30-05' AND
            b.d=timestamptz '2024-03-11 03:30-05'"""),
        "numeric scale": single("pivot_scale"),
        "volatile join": single("pivot_input JOIN pivot_join "
                                "ON k=x AND nextval('pivot_ctr')<3"),
        "lateral input": single("pivot_input CROSS JOIN LATERAL "
                                "(SELECT nextval('pivot_ctr')+k) x"),
        "aggregate transition": single("pivot_input", "pivot_sum"),
        "unused sum overflow": single("pivot_large"),
    }
    if int(sql(db, "SELECT count(*) FROM pg_collation WHERE collprovider='i'")):
        sql(db, """
            CREATE TABLE pivot_disc (k int, d text COLLATE "C", v int);
            INSERT INTO pivot_disc VALUES (1,'A',10),(1,'a',15),(1,'b',20);
        """)
        sql(db, "CREATE TABLE pivot_words (k int,d int,v text COLLATE ci_test); "
                "INSERT INTO pivot_words VALUES (1,1,'A'),(1,1,'a'),(1,2,'B')")
        cases["tied text maximum"] = """
            WITH t AS (SELECT k,d,max(v) s FROM pivot_words GROUP BY k,d)
            SELECT a.s,b.s FROM t a,t b WHERE a.k=b.k AND a.d=1 AND b.d=2
              AND a.s>'' AND b.s>'';
        """
        cases["different discriminator collation"] = single(
            "pivot_disc", predicate="a.d='a' COLLATE ci_test AND b.d='b' COLLATE ci_test")

    many = ",".join(f"sum(v) s{i}" for i in range(560))
    cases.update({
        "intermediate rounding": """
            WITH t AS (
                SELECT k,d,sum(v) s FROM pivot_round WHERE d=1 GROUP BY k,d
                UNION ALL SELECT k,d,sum(v::real) FROM pivot_round WHERE d=2 GROUP BY k,d
                UNION ALL SELECT k,d,sum(v::float8) FROM pivot_round WHERE d=3 GROUP BY k,d)
            SELECT a.k,a.s,b.s FROM t a,t b
            WHERE a.k=b.k AND a.d=1 AND b.d=2 AND a.s>0 AND b.s>0;
        """,
        "volatile argument default": single(
            "pivot_input", predicate="a.d=pivot_default() AND b.d=2"),
        "synthetic null causes an error": """
            WITH t AS (SELECT k,d,sum(v) s FROM pivot_sparse GROUP BY k,d)
            SELECT a.k,a.s,b.s FROM t a,t b
            WHERE a.k=b.k AND a.d=1 AND b.d=2 AND a.s+b.s>0
              AND CASE WHEN a.s IS NULL THEN 1/(a.k-a.k) ELSE a.s END > 0;
        """,
        "too many clone columns": f"""
            WITH t AS (SELECT k,d,{many} FROM pivot_sparse GROUP BY k,d)
            SELECT a.k,a.s0,b.s0 FROM t a,t b
            WHERE a.k=b.k AND a.d=1 AND b.d=2 AND a.s0>0 AND b.s0>0;
        """,
        "materialized fence": single("pivot_input").replace("t AS (", "t AS MATERIALIZED ("),
    })
    cases.update({
        "non-strict UNION cast": """
            WITH t AS (SELECT k,d,sum(v) s FROM pivot_cash GROUP BY k,d
                       UNION ALL SELECT k,d,sum(v) FROM pivot_float GROUP BY k,d)
            SELECT a.k,a.s,b.s FROM t a,t b WHERE a.k=b.k AND a.d=1 AND b.d=2
              AND a.s>0 AND b.s>0 ORDER BY a.k;
        """,
        "tied numeric minimum": """
            SET enable_hashagg=off;
            WITH t AS (SELECT k,d,min(v) s FROM pivot_ties GROUP BY k,d)
            SELECT a.k FROM t a,t b WHERE a.k=b.k AND a.d=1 AND b.d=2 AND a.s>0
              AND CASE WHEN a.s>0 THEN b.s/a.s ELSE NULL END > 0.33333333333333333333
            ORDER BY a.k;
        """,
        "sibling CTE with a hidden cast": """
            WITH t AS (SELECT k,txt,d,sum(v) s FROM pivot_sales GROUP BY k,txt,d),
                 u AS (SELECT ''::text || flag AS ff FROM pivot_flags WHERE k=1)
            SELECT a.k,b.k FROM t a,t b,u
            WHERE a.d=1 AND b.d=2 AND a.s>0 AND b.s>0 AND a.k=b.k AND u.ff=a.txt
            ORDER BY a.k;
        """,
        "custom default varchar equality": single("pivot_ci").replace("a.k=b.k AND", ""),
        "custom varchar branch merge": """
            WITH t AS (
                SELECT k,sum(v) s,'x'::text AS tag FROM pivot_ci WHERE d=1 GROUP BY k
                UNION ALL SELECT k,sum(v) s,'y'::text FROM pivot_ci WHERE d=2 GROUP BY k)
            SELECT a.k,b.k,a.s,b.s FROM t a,t b
            WHERE a.tag='x' AND b.tag='y' AND a.s>0 AND b.s>0;
        """,
        "redirected sort": single("pivot_input").replace(";", " ORDER BY a.s;"),
        "virtual year before join": single("pivot_gen JOIN pivot_dim ON k=id"),
        "custom sort comparator": single("pivot_sort").replace(
            ";", " ORDER BY a.k USING @< LIMIT 5;"),
        "computed row limit": single("pivot_input").replace(";", " LIMIT 1+1;"),
        "array element comparator": """
            WITH t AS (SELECT k,d,sum(v) s,'{A}'::pivot_tag[] AS tag FROM pivot_sparse GROUP BY k,d)
            SELECT a.k,a.s,b.s FROM t a,t b
            WHERE a.k=b.k AND a.tag='{A}'::pivot_tag[] AND b.tag='{A}'::pivot_tag[]
              AND a.d=1 AND b.d=2 AND a.s>0 AND b.s>0 ORDER BY a.k;
        """,
        "SQL JSON dispatch": single("pivot_hidden WHERE (json_array(tag)->>0)||''='1'"),
        "polymorphic concatenation": single("pivot_hidden WHERE (''::text || tag)||''='1'"),
        "hidden cast in ON": single(
            "pivot_hidden JOIN pivot_join ON k=x AND (''::text || tag)||''='1'"),
        "inherited key dependency": single("pivot_parent").replace("GROUP BY k,d", "GROUP BY k"),
        "enum group": single("pivot_enum"),
        "indirect cast": single(
            "pivot_text", predicate="a.d=to_json('one'::pivot_key)#>>'{}' AND b.d='2'"),
        "domain check": single("pivot_input").replace("sum(v)", "sum(v::pivot_domain)"),
        "domain predicate": single("pivot_input", predicate="a.d=1::pivot_domain AND b.d=2"),
        "storage representation": union("pivot_plain", "pivot_compressed").replace(
            "SELECT a.s,b.s", "SELECT pg_column_size(a.k),pg_column_size(b.k),a.s,b.s"),
        "overflow before join rejection": """
            WITH t AS (SELECT k,d,sum(v) s,sum(w) t FROM pivot_ratio GROUP BY k,d)
            SELECT a.k,a.s,b.s FROM t a,t b WHERE a.k=b.k AND a.d=1 AND b.d=2
              AND a.s>0 AND CASE WHEN a.s>0 THEN a.t/a.s ELSE NULL END > b.s;
        """,
    })
    # Reordering a requested group can overflow an intermediate sum even
    # when its final value fits. Keep the ordinary sorted aggregate.
    for agg, col, typ in (("sum", "v", "money"), ("sum", "w", "interval"),
                          ("avg", "w", "interval")):
        stmt = single("pivot_amounts", agg).replace("(v)", f"({col})")
        cases[f"{agg} {typ} overflow"] = "SET enable_hashagg=off;" + stmt.replace(
            "s>0", f"s>'0'::{typ}")
    failures = []
    for label, query in cases.items():
        def run(mode):
            return psql_both(db, f"""
                SET client_min_messages=debug1;
                SET TIME ZONE 'America/Chicago';
                SET lakehouse.cte_pivot={mode};
                ALTER SEQUENCE pivot_ctr RESTART WITH 1;
                {query}
                SELECT last_value,is_called FROM pivot_ctr;
            """)
        expected, _ = run("off")
        try:
            actual, trace = run("on")
        except RuntimeError as exc:
            failures.append((label, str(exc)[-250:]))
            continue
        reasons = {"custom sort comparator": "custom ORDER BY operator",
                   "redirected sort": "ORDER BY over redirected aggregate"}
        if label in reasons and "cte-pivot: declined: " + reasons[label] not in trace:
            failures.append((label, "missing decline reason"))
        if sorted(expected.splitlines()) != sorted(actual.splitlines()):
            failures.append((label, expected, actual))
        if ("cte-pivot: folded" in trace) != (label == "unused sum overflow"):
            failures.append((label, "unexpected fold decision"))
    assert not failures, failures

    # Predicate pushdown must not suppress an error inside a materialization fence.
    sql(db, "INSERT INTO pivot_sparse VALUES (1,3,0)")
    fenced = single("pivot_sparse").replace("t AS (", "t AS MATERIALIZED (").replace(
        "sum(v)", "sum(10/v)")
    for mode in ("off", "on"):
        for materialization in ("MATERIALIZED", ""):
            stmt = fenced.replace("MATERIALIZED", materialization)
            sql(db, f"SET lakehouse.cte_pivot={mode}; " + stmt, error="22012")

    # The default CTE permits pruning an unused year. An explicit
    # materialization fence must still evaluate its overflowing SUM.
    sql(db, "INSERT INTO pivot_large VALUES (1,3,1e308),(1,3,1e308)")
    ordinary = single("pivot_large")
    pinned = ordinary.replace("t AS (", "t AS MATERIALIZED (")
    for mode in ("off", "on"):
        sql(db, f"SET lakehouse.cte_pivot={mode}; " + pinned, error="22003")
    sql(db, "SET lakehouse.cte_pivot=off; " + ordinary, error="22003")
    assert sql(db, "SET lakehouse.cte_pivot=on; " + ordinary) == "1|1|1e+308|1e+308"


def check_prepared_permissions(db, query, expected, grants, setup=""):
    # The merge adds an aggregate absent from the SQL. A prepared
    # statement must also work across role and function grant changes.
    role = "pivot_reader_" + os.urandom(5).hex()
    grant_rows, grant_trace = psql_both(db, setup + f"""
        BEGIN;
        CREATE ROLE {role};
        {grants.format(role=role)}
        REVOKE EXECUTE ON FUNCTION pg_catalog.any_value(anyelement) FROM PUBLIC;
        SET LOCAL client_min_messages = debug1;
        SET LOCAL lakehouse.cte_pivot = on;
        SET LOCAL plan_cache_mode = force_generic_plan;
        PREPARE tagged AS {query.rstrip().rstrip(";")};
        EXECUTE tagged;
        SET LOCAL ROLE {role};
        EXECUTE tagged;
        RESET ROLE;
        GRANT EXECUTE ON FUNCTION pg_catalog.any_value(anyelement) TO {role};
        SET LOCAL ROLE {role};
        EXECUTE tagged;
        RESET ROLE;
        REVOKE EXECUTE ON FUNCTION pg_catalog.any_value(anyelement) FROM {role};
        SET LOCAL ROLE {role};
        EXECUTE tagged;
        ROLLBACK;
    """)
    assert grant_rows.strip().splitlines() == expected * 4, grant_rows
    folds = [line for line in grant_trace.splitlines() if "cte-pivot: folded" in line]
    assert ["(merged)" in line for line in folds] == [True, False, True, False], folds


def check_registered_setting(db, *, stock):
    # SHOW can read an inert custom placeholder. Inspect the registered GUC.
    legacy = "SET lakehouse.q4_pivot = on;"
    if stock:
        setup = "LOAD 'anvai_lake_fdw'; " + legacy
    else:
        sql(db, "SET lakehouse.q4_pivot = off;", error="42602")
        setup = ""
    actual = sql(db, setup + """
        SELECT name, setting FROM pg_settings
        WHERE name IN ('lakehouse.q4_pivot', 'lakehouse.cte_pivot');
    """)
    assert actual == ("lakehouse.cte_pivot|off" if stock else "lakehouse.cte_pivot|on"), actual


def main():
    if not __debug__:
        raise RuntimeError("the CTE-pivot fixture requires Python assertions")
    name = "ctepivot_" + os.urandom(4).hex()
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 "
                    f"ENCODING 'UTF8' LOCALE 'C'")
    try:
        check_registered_setting(name, stock=False)
        sql(name, SETUP)

        # gate OFF: the ordinary plan is the oracle
        out_off, err_off = psql_both(
            name, "SET lakehouse.cte_pivot = off;\n" + QUERY)
        assert out_off.strip() == ORACLE, f"oracle mismatch: {out_off!r}"
        assert "cte-pivot: folded" not in err_off, err_off

        # gate ON: fold must engage and results must be identical
        out_on, err_on = psql_both(
            name, "SET client_min_messages = debug1;\n"
                  "SET lakehouse.cte_pivot = on;\n" + QUERY)
        assert out_on.strip() == ORACLE, f"folded result mismatch: {out_on!r}"
        assert "cte-pivot: folded 2 references into 2 keys" in err_on, err_on

        check_prepared_permissions(name, QUERY, [ORACLE], "GRANT SELECT ON sales_a, sales_b TO {role};")

        # every reference shape that must decline leaves results intact
        declines = {
            "unconditioned reference": """
                WITH cte AS (
                    SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) FROM sales_b GROUP BY cust, yr)
                SELECT count(*) FROM cte t1, cte t2
                WHERE t1.cust = t2.cust AND t1.yr = 2001;
            """,
            "OR over redirected column": """
                WITH cte AS (
                    SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
                SELECT count(*) FROM cte t1, cte t2
                WHERE t1.cust = t2.cust AND t1.yr = 2001 AND t2.yr = 2002
                  AND (t1.ytotal > 0 OR t2.ytotal > 0);
            """,
            "COALESCE absorbs NULL": """
                WITH cte AS (
                    SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
                SELECT count(*) FROM cte t1, cte t2
                WHERE t1.cust = t2.cust AND t1.yr = 2001 AND t2.yr = 2002
                  AND coalesce(t1.ytotal, 0) + coalesce(t2.ytotal, 0) > 0;
            """,
        }
        for label, q in declines.items():
            out, err = psql_both(
                name, "SET client_min_messages = debug1;\n"
                      "SET lakehouse.cte_pivot = on;\n" + q)
            assert "cte-pivot: folded" not in err, f"{label}: fold must decline"
            out_off2, _ = psql_both(
                name, "SET lakehouse.cte_pivot = off;\n" + q)
            assert out.strip() == out_off2.strip(), \
                f"{label}: decline path changed results ({out!r} vs {out_off2!r})"

        # ---- mixed branch types (real TPC-DS schemas mix numeric and
        # double precision money columns): the set-op machinery coerces
        # each branch's clone to the resolved CTE type
        sql(name, """
            CREATE TABLE m_a (cust int, yr int, amt numeric);
            CREATE TABLE m_b (cust int, yr int, amt double precision);
            INSERT INTO m_a VALUES (1,2001,10::numeric),(1,2002,20::numeric),
                                   (2,2001,30::numeric);
            INSERT INTO m_b VALUES (1,2001,100),(1,2002,200);
        """)
        mixed = """
            WITH t AS (
                SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM m_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM m_b GROUP BY cust, yr)
            SELECT t1.cust, t1.ytotal, t2.ytotal FROM t t1, t t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002 + 0
              AND t1.ytotal > 0 AND t2.ytotal > 0
            ORDER BY t1.cust;
        """
        out_offm, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + mixed)
        out_onm, err_onm = psql_both(
            name, "SET client_min_messages = debug1;\n"
                  "SET lakehouse.cte_pivot = on;\n" + mixed)
        assert out_onm.strip() == "1|10|200", f"mixed-type fold wrong: {out_onm!r}"
        assert out_onm.strip() == out_offm.strip(), "mixed-type A/B mismatch"
        assert "cte-pivot: folded 2 references into 2 keys" in err_onm, err_onm

        # ---- review round-8 regressions: each must either decline
        # pre-mutation (gate on == gate off) or fold without changing rows

        # blocker 1: non-trailing discriminator groupexpr (branch GROUP BY
        # orders differ) — fold must decline, never half-mutate
        blocker1 = """
            WITH v AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(amt) ytotal FROM sales_b GROUP BY yr, cust)
            SELECT count(*) FROM v t1, v t2
            WHERE t1.cust = t2.cust AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0 AND t2.ytotal > 0;
        """
        # blocker 2: ref's agg column consumed in HAVING / join ON /
        # SubLink subselect — remap does not cover those locations
        having_case = """
            WITH cte AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
            SELECT count(*) FROM cte t1, cte t2
            WHERE t1.cust = t2.cust AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0
            GROUP BY t1.cust HAVING sum(t1.ytotal) > 10;
        """
        on_case = """
            WITH cte AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
            SELECT count(*) FROM cte t1 JOIN cte t2
              ON t1.cust = t2.cust AND t2.ytotal < 50
            WHERE t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0;
        """
        sublink_case = """
            WITH cte AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
            SELECT count(*) FROM cte t1
            WHERE t1.yr = 2001 AND t1.ytotal > 0
              AND EXISTS (SELECT 1 FROM sales_b b
                          WHERE b.cust = t1.cust AND b.amt < t1.ytotal);
        """
        whole_row_case = """
            WITH cte AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
            SELECT count(*) FROM cte t1, cte t2
            WHERE t1.cust = t2.cust AND t1.yr = 2001 AND t2.yr = 2002
              AND t1 > t2;
        """
        subselect_on_case = """
            WITH cte AS (
                SELECT cust, yr, sum(amt) ytotal FROM sales_a GROUP BY cust, yr)
            SELECT count(*) FROM cte t1
            WHERE t1.yr = 2001 AND t1.ytotal > 0
              AND EXISTS (SELECT 1 FROM sales_a x1 JOIN sales_a x2
                            ON x1.cust = x2.cust AND x2.amt < t1.ytotal
                          WHERE x1.yr = 2002);
        """
        for label, q in {
            "non-trailing groupexpr": blocker1,
            "HAVING over agg col": having_case,
            "join ON over agg col": on_case,
            "SubLink interior agg col": sublink_case,
            "subselect ON over agg col": subselect_on_case,
            "whole-row ref": whole_row_case,
        }.items():
            out_on2, err_on2 = psql_both(
                name, "SET client_min_messages = debug1;\n"
                      "SET lakehouse.cte_pivot = on;\n" + q)
            out_off2, _ = psql_both(
                name, "SET lakehouse.cte_pivot = off;\n" + q)
            assert out_on2.strip() == out_off2.strip(), \
                f"{label}: gate A/B mismatch ({out_on2!r} vs {out_off2!r})"
            # either declined pre-mutation, or (if folded) results held —
            # the A/B equality above is the binding assertion

        # ---- real-q4 shape: a reference whose aggregate is consumed ONLY
        # inside a CASE ratio (no >0 guard) — the walker NULL-children
        # convention regression (round-9 ds3 decline)
        case_only = """
            WITH year_total AS (
                SELECT cust, yr, sum(amt) ytotal, 'a'::text sale_type
                FROM sales_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(amt) ytotal, 'b'::text sale_type
                FROM sales_b GROUP BY cust, yr)
            SELECT t1.cust, t1.ytotal, t2.ytotal
            FROM year_total t1, year_total t2
            WHERE t1.cust = t2.cust
              AND t1.sale_type = 'a' AND t2.sale_type = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0
              AND CASE WHEN t1.ytotal > 0
                       THEN t2.ytotal / t1.ytotal
                       ELSE NULL END > 0
            ORDER BY t1.cust;
        """
        out_off3, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n"
                                     + case_only)
        out_on3, err_on3 = psql_both(
            name, "SET client_min_messages = debug1;\n"
                  "SET lakehouse.cte_pivot = on;\n" + case_only)
        assert "cte-pivot: folded 2 references into 2 keys" in err_on3, \
            f"CASE-only shape must fold: {err_on3!r}"
        assert out_on3.strip() == "1|10|200", f"CASE-only fold wrong: {out_on3!r}"
        assert out_on3.strip() == out_off3.strip(), "CASE-only A/B mismatch"

        # B5-A1 + B5-C: mutually-exclusive UNION ALL branches merge via
        # any_value() and push live non-constant discriminator disjunctions into
        # every leaf scan (the outer self-join stays intact).
        assert "(merged)" in err_on3, f"expected (merged) receipt: {err_on3!r}"
        plan_merged = sql(name, "SET lakehouse.cte_pivot = on; EXPLAIN (COSTS OFF, VERBOSE) " + case_only)
        assert "any_value(" in plan_merged, (
            "expected B5-A1 any_value() branch merge in plan", plan_merged)
        assert "Filter: (sales_a.yr = 2001)" in plan_merged or "Filter: (yr = 2001)" in plan_merged, (
            "expected B5-C discriminator pushdown into sales_a leaf scan", plan_merged)
        assert "Filter: (sales_b.yr = 2002)" in plan_merged or "Filter: (yr = 2002)" in plan_merged, (
            "expected B5-C discriminator pushdown into sales_b leaf scan", plan_merged)

        # NULL join-key safety under merged CTE (GROUP BY groups NULLs, while
        # outer self-join `=` rejects NULLs).
        sql(name, "INSERT INTO sales_a VALUES (NULL, 2001, 50); "
                  "INSERT INTO sales_b VALUES (NULL, 2002, 500);")
        out_null_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + case_only)
        out_null_on, _ = psql_both(name, "SET lakehouse.cte_pivot = on;\n" + case_only)
        assert out_null_on.strip() == out_null_off.strip() == "1|10|200", (out_null_on, out_null_off)
        sql(name, "DELETE FROM sales_a WHERE cust IS NULL; DELETE FROM sales_b WHERE cust IS NULL;")

        # Soundness fix 1: COUNT(col) returns 0 on empty FILTER (agginitval != NULL)
        # and MUST be declined.
        count_col_q = """
            WITH yt AS (
                SELECT cust, yr, count(amt) cnt, 'a'::text st FROM sales_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, count(amt) cnt, 'b'::text st FROM sales_b GROUP BY cust, yr)
            SELECT t1.cust, t1.cnt, t2.cnt FROM yt t1, yt t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002 AND t1.cnt >= 0 AND t2.cnt >= 0
            ORDER BY t1.cust;
        """
        c_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + count_col_q)
        c_on, c_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                      "SET lakehouse.cte_pivot = on;\n" + count_col_q)
        assert "cte-pivot: folded" not in c_err, f"COUNT(col) must decline: {c_err!r}"
        assert c_on.strip() == c_off.strip(), (c_on, c_off)

        # Soundness fix 2: CASE ... ELSE 0.0 WITHOUT top-level strict guard on
        # the WHEN ref MUST decline, whereas WITH top-level > 0 guard (q11
        # shape) folds safely and matches off.
        bad_else0 = """
            WITH yt AS (
                SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
            SELECT t1.cust FROM yt t1, yt t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND CASE WHEN t1.ytotal > 0 THEN t2.ytotal / t1.ytotal ELSE 0.0 END >= 0
            ORDER BY t1.cust;
        """
        b_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + bad_else0)
        b_on, b_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                      "SET lakehouse.cte_pivot = on;\n" + bad_else0)
        assert "cte-pivot: folded" not in b_err, f"unguarded ELSE 0.0 must decline: {b_err!r}"
        assert b_on.strip() == b_off.strip(), (b_on, b_off)

        q11_else0 = """
            WITH yt AS (
                SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
            SELECT t1.cust FROM yt t1, yt t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0
              AND CASE WHEN t1.ytotal > 0 THEN t2.ytotal / t1.ytotal ELSE 0.0 END > 0
            ORDER BY t1.cust;
        """
        g_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + q11_else0)
        g_on, g_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                      "SET lakehouse.cte_pivot = on;\n" + q11_else0)
        assert "cte-pivot: folded 2 references into 2 keys" in g_err, f"guarded q11 ELSE 0.0 must fold: {g_err!r}"
        assert g_on.strip() == g_off.strip() == "1", (g_on, g_off)

        # J subset G duplicate-customer_id preservation: two distinct (cid, cname)
        # tuples share cid='C1'.  Fix B5-A1 merges branches cleanly into 1 row per
        # (cid, cname) while keeping the outer self-join intact.
        sql(name, """
            CREATE TABLE dup_a (cid text, cname text, yr int, amt numeric);
            CREATE TABLE dup_b (cid text, cname text, yr int, amt numeric);
            INSERT INTO dup_a VALUES ('C1', 'Alice', 2001, 10), ('C2', 'Carol', 2001, 20), ('C2', 'Carol', 2002, 40);
            INSERT INTO dup_b VALUES ('C1', 'Bob', 2002, 200), ('C2', 'Carol', 2002, 100);
        """)
        dup_q = """
            WITH yt AS (
                SELECT cid, cname, yr, sum(amt) ytotal, 'a'::text st FROM dup_a GROUP BY cid, cname, yr
                UNION ALL
                SELECT cid, cname, yr, sum(amt) ytotal, 'b'::text st FROM dup_b GROUP BY cid, cname, yr)
            SELECT t1.cid, t1.cname, t2.cname, t1.ytotal, t2.ytotal
            FROM yt t1, yt t2
            WHERE t1.cid = t2.cid AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0 AND t2.ytotal > 0
            ORDER BY t1.cid, t1.cname, t2.cname;
        """
        d_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + dup_q)
        d_on, d_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                      "SET lakehouse.cte_pivot = on;\n" + dup_q)
        assert "(merged)" in d_err, f"J subset G must merge branches cleanly: {d_err!r}"
        assert d_on.strip() == d_off.strip(), (d_on, d_off)
        assert "C1|Alice|Bob|10|200" in d_on, d_on

        # q74 shape: MAX(...) with pre-existing WHERE yr IN (2001, 2002) in leaves.
        q74 = """
            WITH yt AS (
                SELECT cust, yr, max(amt) ytotal, 'a'::text st FROM sales_a WHERE yr IN (2001, 2002) GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, max(amt) ytotal, 'b'::text st FROM sales_b WHERE yr IN (2001, 2002) GROUP BY cust, yr)
            SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.ytotal > 0
              AND CASE WHEN t1.ytotal > 0 THEN t2.ytotal / t1.ytotal ELSE NULL END > 0
            ORDER BY t1.cust;
        """
        q74_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + q74)
        q74_on, q74_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                          "SET lakehouse.cte_pivot = on;\n" + q74)
        # Float extrema can distinguish signed zero on a tie. Preserve
        # ordinary evaluation and also exercise a fixed-scale positive case.
        assert "cte-pivot: folded" not in q74_err, q74_err
        assert q74_on.strip() == q74_off.strip() == "1|10|200", (q74_on, q74_off)
        for src in ("sales_a", "sales_b"):
            sql(name, f"CREATE TABLE fixed_{src} AS "
                      f"SELECT cust, yr, amt::numeric(12,0) AS amt FROM {src}")
        fixed_max = q74.replace("FROM sales_", "FROM fixed_sales_")
        q74_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off; " + fixed_max)
        q74_on, q74_err = psql_both(name, "SET client_min_messages = debug1; "
                                          "SET lakehouse.cte_pivot = on; " + fixed_max)
        assert "cte-pivot: folded 2 references into 2 keys" in q74_err, q74_err
        assert q74_on.strip() == q74_off.strip() == "1|10|200", (q74_on, q74_off)

        # Preserve the integer membership proof boundary before constant folding.
        for expr, eligible in (("2001+1", True), ("2002+cust-cust", False),
                               ("4004/2", False), ("NULL", False)):
            case = fixed_max.replace("2001, 2002", "2001, " + expr)
            normal, _ = psql_both(name, "SET lakehouse.cte_pivot = off; " + case)
            folded, debug = psql_both(name, "SET client_min_messages = debug1; "
                                      "SET lakehouse.cte_pivot = on; " + case)
            assert ("cte-pivot: folded" in debug) == eligible, (expr, debug)
            assert folded == normal, (expr, folded, normal)

        overflow = fixed_max.replace("2001, 2002", "2001, 2147483647+1")
        for fold in ("off", "on"):
            stmt = f"SET client_min_messages=debug1; SET lakehouse.cte_pivot={fold}; " + overflow
            result = subprocess.run(PSQL + ["-v", "VERBOSITY=verbose", "-d", name],
                                    input=stmt, capture_output=True, text=True, timeout=35)
            assert result.returncode and "ERROR:  22003:" in result.stderr, result
            assert "cte-pivot: folded" not in result.stderr, result.stderr


        # ---- Round-1 review hardening pins: every adversarial shape must
        # match gate=off bit-for-bit with zero crashes or planner errors.
        sql(name, """
            CREATE TABLE multi_a (cust int, yr int, a1 float8, a2 float8);
            CREATE TABLE multi_b (cust int, yr int, a1 float8, a2 float8);
            INSERT INTO multi_a VALUES (1, 2001, 10, NULL), (2, 2001, 20, 5);
            INSERT INTO multi_b VALUES (1, 2002, 100, NULL), (2, 2002, 200, 50);

            CREATE TABLE num_a (cust numeric, yr int, amt float8);
            CREATE TABLE num_b (cust numeric, yr int, amt float8);
            INSERT INTO num_a VALUES (1.0, 2001, 10);
            INSERT INTO num_b VALUES (1.00, 2002, 200);

            CREATE TABLE flt_a (cust float8, yr int, amt float8);
            CREATE TABLE flt_b (cust float8, yr int, amt float8);
            INSERT INTO flt_a VALUES ('-0.0'::float8, 2001, 10);
            INSERT INTO flt_b VALUES ('0.0'::float8, 2002, 200);

            CREATE TABLE tz_a (cust timetz, yr int, amt float8);
            CREATE TABLE tz_b (cust timetz, yr int, amt float8);
            INSERT INTO tz_a VALUES ('12:00:00+00'::timetz, 2001, 10);
            INSERT INTO tz_b VALUES ('13:00:00+01'::timetz, 2002, 200);

            CREATE TABLE bp_a (cust char(2), yr int, amt float8);
            CREATE TABLE bp_b (cust char(4), yr int, amt float8);
            INSERT INTO bp_a VALUES ('a', 2001, 10);
            INSERT INTO bp_b VALUES ('a', 2002, 200);

            CREATE TABLE xid_a (cust xid, yr int, amt float8);
            CREATE TABLE xid_b (cust xid, yr int, amt float8);
            INSERT INTO xid_a VALUES ('100'::xid, 2001, 10);
            INSERT INTO xid_b VALUES ('100'::xid, 2002, 200);

            CREATE TABLE promo_a (cust int, yr int, amt float8);
            CREATE TABLE promo_b (cust int, yr numeric, amt float8);
            INSERT INTO promo_a VALUES (1, 2001, 10);
            INSERT INTO promo_b VALUES (1, 2002, 200);

            CREATE TABLE junk_a (cust int, extra int, yr int, amt float8);
            CREATE TABLE junk_b (cust int, extra int, yr int, amt float8);
            INSERT INTO junk_a VALUES (1, 1, 2001, 5), (1, 2, 2001, 7);
            INSERT INTO junk_b VALUES (1, 1, 2002, 100), (1, 2, 2002, 200);

            CREATE TABLE pk_c (cust int PRIMARY KEY, cname text);
            INSERT INTO pk_c VALUES (1, 'Alice');

            CREATE FUNCTION q4p_sfunc(int, float8) RETURNS int
                LANGUAGE sql IMMUTABLE AS 'SELECT COALESCE($1, 0) + 1';
            CREATE FUNCTION q4p_ffunc(int) RETURNS int
                LANGUAGE sql IMMUTABLE AS 'SELECT COALESCE($1, 0)';
            CREATE AGGREGATE q4p_cnt(float8) (
                sfunc = q4p_sfunc, stype = int, finalfunc = q4p_ffunc
            );
        """)

        # Multi-agg with only a1 guarded while a2 is NULL: folds AND keeps cust=1
        multi_q = """
            WITH yt AS (
                SELECT cust, yr, sum(a1) a1, sum(a2) a2, 'a'::text st FROM multi_a GROUP BY cust, yr
                UNION ALL
                SELECT cust, yr, sum(a1) a1, sum(a2) a2, 'b'::text st FROM multi_b GROUP BY cust, yr)
            SELECT t1.cust, t1.a1, t1.a2, t2.a1, t2.a2 FROM yt t1, yt t2
            WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
              AND t1.yr = 2001 AND t2.yr = 2002
              AND t1.a1 > 0 AND t2.a1 > 0
            ORDER BY t1.cust;
        """
        m_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + multi_q)
        m_on, m_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                      "SET lakehouse.cte_pivot = on;\n" + multi_q)
        assert "cte-pivot: folded 2 references into 2 keys" in m_err, m_err
        assert m_on.strip() == m_off.strip() == "1|10||100|\n2|20|5|200|50", (m_on, m_off)

        # Must-decline adversarial shapes (exact A/B parity + no fold)
        must_decline = {
            "CASE ELSE 0.0 reachable for t2 (t1 guarded by >=0, WHEN checks >0)": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal >= 0
                  AND CASE WHEN t1.ytotal > 0 THEN t2.ytotal / t1.ytotal ELSE 0.0 END >= 0
                ORDER BY t1.cust;
            """,
            "multi-WHEN CASE short-circuit": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0
                  AND CASE WHEN t2.ytotal > 0 THEN t2.ytotal
                           WHEN t1.ytotal > 0 THEN 1.0 ELSE NULL END > 0
                ORDER BY t1.cust;
            """,
            "ScalarArrayOpExpr = ALL(empty array)": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0
                  AND t2.ytotal = ALL(ARRAY[]::float8[])
                ORDER BY t1.cust;
            """,
            "SELECT discriminator column": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.yr, t1.st, t2.st, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002
                  AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "non-group derived output and branch constant": """
                WITH yt AS (
                    SELECT cust, cust * 10 AS c10, 'store'::text AS lbl, yr, sum(amt) ytotal, 'a'::text st
                    FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, cust * 10 AS c10, 'web'::text AS lbl, yr, sum(amt) ytotal, 'b'::text st
                    FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.c10, t1.lbl, t2.lbl, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "PK-dependent non-GROUP-BY output": """
                WITH yt AS (
                    SELECT c.cust, c.cname, a.yr, sum(a.amt) ytotal, 'a'::text st
                    FROM pk_c c JOIN sales_a a ON c.cust = a.cust GROUP BY c.cust, a.yr
                    UNION ALL
                    SELECT c.cust, c.cname, b.yr, sum(b.amt) ytotal, 'b'::text st
                    FROM pk_c c JOIN sales_b b ON c.cust = b.cust GROUP BY c.cust, b.yr)
                SELECT t1.cust, t1.cname, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "derived aggregate sum(amt)*2": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, sum(amt) * 2 AS dbl, 'a'::text st
                    FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, sum(amt) * 2 AS dbl, 'b'::text st
                    FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t1.dbl, t2.ytotal, t2.dbl FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "non-strict finalfunc custom aggregate": """
                WITH yt AS (
                    SELECT cust, yr, q4p_cnt(amt) cnt, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, q4p_cnt(amt) cnt, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.cnt, t2.cnt FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.cnt >= 0 AND t2.cnt >= 0
                ORDER BY t1.cust;
            """,
            "non-equality discriminator >=": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr >= 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0
                ORDER BY t1.cust, t1.ytotal;
            """,
            "reversed cross-type discriminator": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND 2001::int8 = t1.yr AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "asymmetric Var discriminator": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t1.ytotal > 0 AND t2.ytotal > 0
                ORDER BY t1.cust, t2.ytotal;
            """,
            "cross-branch discriminator type promotion": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM promo_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM promo_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "resjunk GROUP BY column": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM junk_a GROUP BY cust, extra, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM junk_b GROUP BY cust, extra, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0
                ORDER BY t1.ytotal, t2.ytotal;
            """,
            "root EXISTS SubLink reading t1.ytotal": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0
                  AND EXISTS (SELECT 1 FROM sales_a s WHERE s.amt <= t1.ytotal);
            """,
            "whole-row SELECT targetList": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1, t2 FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "LATERAL outer reference": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, lat.x FROM yt t1, yt t2, LATERAL (SELECT t2.ytotal + 1 AS x) lat
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "parent UNION ALL with LIMIT": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr
                    LIMIT 1)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "SRF in leaf targetList": """
                WITH yt AS (
                    SELECT cust, yr, generate_series(1, 2) s, sum(amt) ytotal, 'a'::text st
                    FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, generate_series(1, 2) s, sum(amt) ytotal, 'b'::text st
                    FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.s, t2.s, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0
                ORDER BY t1.s, t2.s;
            """,
            "volatile function in outer WHERE": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0
                  AND random() >= 0;
            """,
            "volatile function in leaf WHERE": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a WHERE random() >= 0 GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr)
                SELECT t1.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
        }
        for label, q in must_decline.items():
            o_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + q)
            o_on, o_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                          "SET lakehouse.cte_pivot = on;\n" + q)
            assert "cte-pivot: folded" not in o_err, f"{label}: must decline ({o_err!r})"
            assert o_on.strip() == o_off.strip(), f"{label}: A/B mismatch ({o_on!r} vs {o_off!r})"

        # Right-nested UNION ALL tree `A UNION ALL (B UNION ALL C)`:
        # cte_pivot_collect_setops_walker must extend BOTH sides without short-circuiting.
        right_union_q = """
            WITH yt AS (
                SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM sales_a GROUP BY cust, yr
                UNION ALL (
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM sales_b GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'c'::text st FROM sales_b GROUP BY cust, yr
                ))
            SELECT t1.cust, t1.ytotal, t2.ytotal, t3.ytotal FROM yt t1, yt t2, yt t3
            WHERE t1.cust = t2.cust AND t1.cust = t3.cust
              AND t1.st = 'a' AND t2.st = 'b' AND t3.st = 'c'
              AND t1.yr = 2001 AND t2.yr = 2002 AND t3.yr = 2002
              AND t1.ytotal > 0 AND t2.ytotal > 0 AND t3.ytotal > 0
            ORDER BY t1.cust;
        """
        ru_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + right_union_q)
        ru_on, ru_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                        "SET lakehouse.cte_pivot = on;\n" + right_union_q)
        assert "cte-pivot: folded 3 references into 3 keys" in ru_err and "(merged)" in ru_err, ru_err
        assert ru_on.strip() == ru_off.strip() == "1|10|200|200", (ru_on, ru_off)

        # Non-mergeable group-key types (equal values with distinct observable
        # representations or non-sortable hash-only xid): fold may run, MUST NOT
        # merge into one representative, and MUST preserve exact representation.
        no_merge_cases = {
            "numeric scale 1.0 vs 1.00": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM num_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM num_b GROUP BY cust, yr)
                SELECT t1.cust::text, t2.cust::text, scale(t1.cust), scale(t2.cust), t1.ytotal, t2.ytotal
                FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "float8 -0.0 vs +0.0": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM flt_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM flt_b GROUP BY cust, yr)
                SELECT t1.cust::text, t2.cust::text, t1.ytotal, t2.ytotal
                FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "timetz zone representation": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM tz_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM tz_b GROUP BY cust, yr)
                SELECT t1.cust::text, t2.cust::text, t1.ytotal, t2.ytotal
                FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "bpchar trailing space length": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM bp_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM bp_b GROUP BY cust, yr)
                SELECT octet_length(t1.cust), octet_length(t2.cust), t1.ytotal, t2.ytotal
                FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
            "xid hash-only non-sortable": """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM xid_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM xid_b GROUP BY cust, yr)
                SELECT t1.cust::text, t1.ytotal, t2.ytotal
                FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """,
        }
        for label, q in no_merge_cases.items():
            o_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + q)
            o_on, o_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                          "SET lakehouse.cte_pivot = on;\n" + q)
            assert "(merged)" not in o_err, f"{label}: must NOT merge ({o_err!r})"
            assert o_on.strip() == o_off.strip(), f"{label}: A/B mismatch ({o_on!r} vs {o_off!r})"

        # Non-deterministic ICU collation (when Postgres is built with ICU):
        # must NOT collapse 'alice' and 'ALICE' into one representative.
        has_icu = sql(name, "SELECT count(*) FROM pg_collation WHERE collprovider = 'i';").strip()
        if int(has_icu) > 0:
            sql(name, """
                CREATE COLLATION ci_test (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
                CREATE TABLE icu_a (cust text COLLATE ci_test, yr int, amt float8);
                CREATE TABLE icu_b (cust text COLLATE ci_test, yr int, amt float8);
                INSERT INTO icu_a VALUES ('alice', 2001, 10);
                INSERT INTO icu_b VALUES ('ALICE', 2002, 200);
            """)
            icu_q = """
                WITH yt AS (
                    SELECT cust, yr, sum(amt) ytotal, 'a'::text st FROM icu_a GROUP BY cust, yr
                    UNION ALL
                    SELECT cust, yr, sum(amt) ytotal, 'b'::text st FROM icu_b GROUP BY cust, yr)
                SELECT t1.cust, t2.cust, t1.ytotal, t2.ytotal FROM yt t1, yt t2
                WHERE t1.cust = t2.cust AND t1.st = 'a' AND t2.st = 'b'
                  AND t1.yr = 2001 AND t2.yr = 2002 AND t1.ytotal > 0 AND t2.ytotal > 0;
            """
            i_off, _ = psql_both(name, "SET lakehouse.cte_pivot = off;\n" + icu_q)
            i_on, i_err = psql_both(name, "SET client_min_messages = debug1;\n"
                                          "SET lakehouse.cte_pivot = on;\n" + icu_q)
            assert "(merged)" not in i_err, f"ICU non-deterministic collation must NOT merge: {i_err!r}"
            assert i_on.strip() == i_off.strip() == "alice|ALICE|10|200", (i_on, i_off)

        check_grouping_boundaries(name)
        print("cte-pivot-check: ok (oracle A/B equal, fold engaged, declines preserved, "
              "mixed types, r8 regressions, CASE-only, B5-A1/C + soundness + hardening)")
    finally:
        sql("postgres", f"DROP DATABASE {name}")


if __name__ == "__main__":
    sys.exit(main())
