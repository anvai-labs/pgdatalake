-- One maintenance batch. Run as the owner in a dedicated psql session.
-- psql -X -v keep_days=14 -v batch_rows=5000 -f scripts/perf/prune_scan_stats.sql
-- Limits are per relation. Re-run outside request processing to drain a backlog.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '15s';
SET LOCAL timezone = 'UTC';

SELECT :'keep_days'::integer BETWEEN 1 AND 36500
   AND :'batch_rows'::integer BETWEEN 1 AND 10000 AS valid_limits \gset
\if :valid_limits
\else
    DO $$ BEGIN RAISE EXCEPTION 'expected keep_days 1..36500 and batch_rows 1..10000'; END $$;
\endif

LOCK TABLE ONLY lakehouse.table_stats, ONLY lakehouse.column_stats IN ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT count(*) FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
        WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_extension'::regclass
          AND d.deptype = 'e' AND e.extname = 'lakehouse'
          AND d.objid IN ('lakehouse.table_stats'::regclass, 'lakehouse.column_stats'::regclass)) <> 2 THEN
        RAISE EXCEPTION 'scan statistics tables must belong to the lakehouse extension';
    END IF;
END
$$;

WITH expired AS (
    SELECT ctid FROM ONLY lakehouse.column_stats
    WHERE captured_at < transaction_timestamp() - make_interval(days => :'keep_days'::integer)
    LIMIT :'batch_rows'::integer FOR UPDATE SKIP LOCKED
)
DELETE FROM ONLY lakehouse.column_stats t USING expired e WHERE t.ctid = e.ctid;

WITH expired AS (
    SELECT ctid FROM ONLY lakehouse.table_stats
    WHERE captured_at < transaction_timestamp() - make_interval(days => :'keep_days'::integer)
    LIMIT :'batch_rows'::integer FOR UPDATE SKIP LOCKED
)
DELETE FROM ONLY lakehouse.table_stats t USING expired e WHERE t.ctid = e.ctid;
COMMIT;
