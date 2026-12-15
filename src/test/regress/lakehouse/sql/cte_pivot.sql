-- Spec 19 §5. Check the plan before constant folding can obscure how
-- the bigint IN list was written. Keep the explicit cast as a control.
LOAD 'lakehouse';
SET lakehouse.cte_pivot = on;
CREATE TEMP TABLE pivot_sales (k int, yr bigint, price numeric(7,2));
DO $test$
DECLARE
    term text;
    plan json;
BEGIN
    FOREACH term IN ARRAY ARRAY['1999+1', '(1999+1)::bigint']
    LOOP
        EXECUTE format($query$
            EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON)
            WITH totals AS (
                SELECT k, yr, max(price) AS amt
                FROM pivot_sales WHERE yr IN (1999, %s) GROUP BY k, yr)
            SELECT a.k FROM totals a, totals b
            WHERE a.k = b.k AND a.yr = 1999 AND b.yr = 2000
              AND a.amt > 0 AND b.amt > a.amt
        $query$, term) INTO plan;
        IF (plan::text LIKE '%FILTER (WHERE%') <> (term = '1999+1') THEN
            RAISE EXCEPTION 'unexpected pivot for %', term;
        END IF;
    END LOOP;
END
$test$;
RESET lakehouse.cte_pivot;

-- Count wrappers over a repeated CTE (q4/q11). The original LIMIT and
-- multiplicities survive. Only the bare count chain admits a child pivot.
INSERT INTO pivot_sales VALUES (1,1999,10),(1,2000,11),(1,2000,12),
    (2,1999,10),(2,2000,20),(3,1999,NULL),(3,2000,5);
DO $test$
DECLARE
    inner_sql text := $q$
        WITH totals AS (
            SELECT k, yr, max(price) AS amt
            FROM pivot_sales WHERE yr IN (1999, 1999+1) GROUP BY k, yr)
        SELECT a.k FROM totals a, totals b
        WHERE a.k = b.k AND a.yr = 1999 AND b.yr = 2000
          AND a.amt > 0 AND b.amt > a.amt ORDER BY a.k LIMIT 1
    $q$;
    wrapped text := format('SELECT count(*) FROM (%s) s', inner_sql);
    stmt text;
    plan json;
    n bigint;
    gate boolean;
BEGIN
    FOREACH gate IN ARRAY ARRAY[false,true] LOOP
        PERFORM set_config('lakehouse.cte_pivot', gate::text, true);
        FOREACH stmt IN ARRAY ARRAY[wrapped,format('SELECT count(*) FROM (%s) s',wrapped)]
        LOOP
            EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) ' || stmt INTO plan;
            IF (plan::text LIKE '%FILTER (WHERE%') <> gate THEN
                RAISE EXCEPTION 'pivot gate % failed for %',gate,stmt;
            END IF;
            EXECUTE stmt INTO n;
            IF n IS DISTINCT FROM 1 THEN
                RAISE EXCEPTION 'unexpected count %',n;
            END IF;
        END LOOP;
    END LOOP;
    FOREACH stmt IN ARRAY ARRAY[
        wrapped || ' WHERE k > 0', wrapped || ' HAVING random() > 0',
        wrapped || ' LIMIT 1', format('SELECT count(k) FROM (%s) s', inner_sql),
        format('SELECT count(*) FILTER (WHERE k > 0) FROM (%s) s',inner_sql),
        format('SELECT count(*) FROM LATERAL (%s) s',inner_sql),
        format('SELECT count(*) FROM (%s) s, (VALUES (1)) v(i)',inner_sql)]
    LOOP
        EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) ' || stmt INTO plan;
        IF plan::text LIKE '%max(%FILTER (WHERE%' THEN
            RAISE EXCEPTION 'unexpected child pivot for %',stmt;
        END IF;
    END LOOP;
END
$test$;
-- The stats hook can act independently of the pivot. The inner totals
-- shadows its outer namesake and must retain the ordinary equality estimate.
DO $test$
DECLARE
    stmt text := $q$
        WITH totals AS MATERIALIZED (SELECT i%2 AS tag FROM generate_series(1,1000) i)
        SELECT a.tag FROM totals a, totals b
        WHERE a.tag=1 AND b.tag=0 AND (SELECT count(*) FROM (
            WITH totals AS MATERIALIZED (SELECT i%5 AS tag FROM generate_series(1,1000) i)
            SELECT * FROM totals c WHERE c.tag=3
        ) shadowed) > 0
    $q$;
    plan jsonb;
    gate boolean;
    estimates int[];
BEGIN
    PERFORM set_config('lakehouse.cte_pivot', 'off', true);
    FOR depth IN 0..2 LOOP
        FOREACH gate IN ARRAY ARRAY[false,true] LOOP
            PERFORM set_config('lakehouse.cte_stats_hook', gate::text, true);
            EXECUTE 'EXPLAIN (FORMAT JSON) ' || stmt INTO plan;
            SELECT array_agg((n->>'Plan Rows')::int ORDER BY n->>'Alias') INTO estimates
            FROM jsonb_path_query(plan, 'strict $.** ? (@."Node Type" == "CTE Scan")', '{}', true) n;
            IF estimates IS DISTINCT FROM
                (CASE WHEN gate THEN ARRAY[500,500,5] ELSE ARRAY[5,5,5] END) THEN
                RAISE EXCEPTION 'CTE estimates at depth %, gate %: %', depth, gate, estimates;
            END IF;
        END LOOP;
        stmt := format('SELECT count(*) FROM (%s) s',stmt);
    END LOOP;
END
$test$;
-- Literal identity belongs to a single CTE output. Repeated text values
-- count once, and bigint values differing in the high bits stay distinct.
DO $test$
DECLARE
    stmt text;
    plan jsonb;
    estimates int[];
BEGIN
    PERFORM set_config('lakehouse.cte_pivot', 'off', true);
    PERFORM set_config('lakehouse.cte_stats_hook', 'on', true);
    FOREACH stmt IN ARRAY ARRAY[
        $q$WITH a AS MATERIALIZED (SELECT i%2 k FROM generate_series(1,1000)i),
                b AS MATERIALIZED (SELECT i%2 k FROM generate_series(1,1000)i)
           SELECT aa.k FROM a aa,a ab,b ba,b bb
           WHERE aa.k=0 AND ab.k=1 AND ba.k=0 AND bb.k=1$q$,
        $q$WITH a AS MATERIALIZED (SELECT (i%2)::text k FROM generate_series(1,1000)i)
           SELECT aa.k FROM a aa,a ab,a ac,a ad
           WHERE aa.k='0' AND ab.k='1' AND ac.k='0' AND ad.k='1'$q$,
        $q$WITH a AS MATERIALIZED (SELECT (1+i%2)*4294967296 k FROM generate_series(1,1000)i)
           SELECT aa.k FROM a aa,a ab,a ac,a ad
           WHERE aa.k=4294967296 AND ab.k=8589934592 AND ac.k=4294967296 AND ad.k=8589934592$q$
    ] LOOP
        EXECUTE format('EXPLAIN (FORMAT JSON) SELECT count(*) FROM (%s) s',stmt) INTO plan;
        SELECT array_agg((n->>'Plan Rows')::int ORDER BY n->>'Alias') INTO estimates
        FROM jsonb_path_query(plan, 'strict $.** ? (@."Node Type" == "CTE Scan")', '{}', true) n;
        IF estimates IS DISTINCT FROM ARRAY[500,500,500,500] THEN
            RAISE EXCEPTION 'unexpected estimates % for %',estimates,stmt;
        END IF;
    END LOOP;
END
$test$;
