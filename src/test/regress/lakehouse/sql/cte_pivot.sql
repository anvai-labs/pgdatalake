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
