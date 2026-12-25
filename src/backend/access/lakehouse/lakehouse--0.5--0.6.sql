-- From 0.5 to 0.6 (2026-12-23): the publisher worker records each table's
-- last attempt, backs off a table that keeps failing, and a view shows what
-- waits to be published.
--
-- Module 04c, slice 3. Before it a table whose publish failed was retried at
-- every cycle, and nothing in SQL said how much work was pending or why a
-- table was behind.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.6'" to load this file. \quit

-- One row per table the worker or a manual publish has attempted. A success
-- is written by the publish itself, in its transaction. A failure is written
-- by the worker in a transaction of its own, since the failed publish rolled
-- back. The row is state of this database and not configuration: it is not
-- dumped, and a restored table starts without one.
CREATE TABLE lakehouse.publisher_state (
    relid                 oid PRIMARY KEY,
    last_attempt_at       timestamptz NOT NULL,
    last_success_at       timestamptz,
    consecutive_failures  integer NOT NULL DEFAULT 0
        CHECK (consecutive_failures >= 0),
    last_error_sqlstate   text,
    last_error            text
) USING heap;
REVOKE ALL ON lakehouse.publisher_state FROM PUBLIC;

-- When the worker may try the table again: after the n-th consecutive
-- failure, min(2^n, 300) seconds after that attempt ended. NULL when the
-- last attempt succeeded. The worker's discovery and the view below both
-- call it, so the rule has one definition.
CREATE FUNCTION lakehouse.publisher_retry_after(
    last_attempt_at timestamptz, consecutive_failures integer)
RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE
RETURN CASE WHEN consecutive_failures > 0 THEN
    last_attempt_at + pg_catalog.make_interval(
        secs => LEAST(
            pg_catalog.power(2::float8, LEAST(consecutive_failures, 20)),
            300::float8))
    END;
COMMENT ON FUNCTION lakehouse.publisher_retry_after(timestamptz, integer) IS
    'module 04c: when the publisher worker may retry a table after consecutive failures; NULL after a success';

-- Whether the worker's two rules hold for a table now: its oldest
-- unpublished segment is at least lakehouse.publish_max_delay old, or its
-- unpublished payloads sum to lakehouse.publish_target_bytes. The worker's
-- own predicate. VOLATILE: it reads the clock at each call, as the worker does.
CREATE FUNCTION lakehouse.publication_due(
    oldest_staged_at timestamptz, pending_bytes bigint)
RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_lakehouse_publication_due'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.publication_due(timestamptz, bigint) IS
    'module 04c: the publisher worker''s due rule (age or size) for a table''s pending work; false for NULL input';

-- A dropped table loses its state row. A trigger of its own: the function
-- behind lakehouse_drop_gc is replaced whole by each version that changes
-- it, and this one has a single statement to keep.
CREATE FUNCTION lakehouse.publisher_state_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lakehouse.publisher_state
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
END $$;
COMMENT ON FUNCTION lakehouse.publisher_state_drop_gc() IS
    'sql_drop event trigger: a dropped table loses its publisher state row';
REVOKE ALL ON FUNCTION lakehouse.publisher_state_drop_gc() FROM PUBLIC;
CREATE EVENT TRIGGER lakehouse_publisher_state_drop_gc ON sql_drop
    EXECUTE FUNCTION lakehouse.publisher_state_drop_gc();

-- What waits to be published, and how the worker fared: one row per table
-- that has unpublished legacy segments or a state row, for the tables the
-- caller may SELECT. SELECT on the view is PUBLIC's; a role reaches it once
-- it has USAGE on the schema, which a deployment grants. The pending columns count what the worker's discovery
-- counts: legacy segments of a table that is not under bound capture. A
-- bound table publishes through the certified ledger; its legacy segments
-- are not counted, and it has a row only if it has a state row.
--
-- auto_publish opens the table as the worker does, so the view waits behind
-- an ACCESS EXCLUSIVE lock on a listed table. The predicate reports false
-- for a table whose options it cannot load, and at present also when the
-- wait is cancelled (module 04c, Status view).
--
-- security_barrier: the view reads two tables the caller cannot, and a
-- caller's own function in a WHERE clause must not see rows of tables the
-- privilege test removes.
CREATE VIEW lakehouse.publication_status WITH (security_barrier) AS
SELECT c.oid::regclass AS relation,
       lakehouse.table_auto_publish(c.oid::regclass) AS auto_publish,
       coalesce(p.pending_segments, 0) AS pending_segments,
       coalesce(p.pending_rows, 0) AS pending_rows,
       coalesce(p.pending_bytes, 0) AS pending_bytes,
       p.oldest_staged_at,
       clock_timestamp() - p.oldest_staged_at AS oldest_age,
       lakehouse.publication_due(p.oldest_staged_at, p.pending_bytes) AS due,
       s.last_attempt_at,
       s.last_success_at,
       coalesce(s.consecutive_failures, 0) AS consecutive_failures,
       s.last_error_sqlstate,
       s.last_error,
       lakehouse.publisher_retry_after(s.last_attempt_at, s.consecutive_failures)
           AS retry_after
  FROM pg_catalog.pg_class c
  LEFT JOIN (
        SELECT d.relid,
               count(*) AS pending_segments,
               sum(d.row_count)::bigint AS pending_rows,
               sum(octet_length(d.payload))::bigint AS pending_bytes,
               min(d.staged_at) AS oldest_staged_at
          FROM lakehouse.lakehouse_delta_segments d
         WHERE NOT d.published
           AND d.authority_id IS NULL
           AND NOT EXISTS (SELECT 1 FROM lakehouse.managed_capture_state m
                            WHERE m.relid = d.relid)
         GROUP BY d.relid) p ON p.relid = c.oid
  LEFT JOIN lakehouse.publisher_state s ON s.relid = c.oid
 WHERE (p.relid IS NOT NULL OR s.relid IS NOT NULL)
   AND has_table_privilege(c.oid, 'SELECT');
COMMENT ON VIEW lakehouse.publication_status IS
    'module 04c: pending legacy segments per table, whether the publisher worker''s rules hold, and its last attempt, failure and retry time; rows for tables the caller may SELECT';
GRANT SELECT ON lakehouse.publication_status TO PUBLIC;
