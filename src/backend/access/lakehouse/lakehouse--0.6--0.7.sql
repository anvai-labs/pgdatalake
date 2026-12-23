-- From 0.6 to 0.7 (2026-12-23): when a table publishes is set per table, per
-- foreign server or for the instance, and the status view shows what applies.
--
-- Module 04c. Before it the age and the size were instance settings alone,
-- and the age could not be switched off.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.7'" to load this file. \quit

-- The values that apply to a table, and whether each comes from the table's
-- option, its foreign server's or the instance's setting. A rule that is off
-- has a NULL value beside its source. All NULL for a relation that is not a
-- readable managed table, or that the caller may not SELECT: the view below
-- calls it for every row.
CREATE FUNCTION lakehouse.publish_policy(
    target regclass,
    OUT max_delay interval, OUT max_delay_source text,
    OUT target_bytes bigint, OUT target_bytes_source text)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_lakehouse_publish_policy'
LANGUAGE C STABLE STRICT;
COMMENT ON FUNCTION lakehouse.publish_policy(regclass) IS
    'module 04c: the age and size at which the publisher worker takes a table, and the source of each: table, server or instance; a NULL value beside a source means that rule is off';

-- Whether the worker's rule holds now for a table's pending work, under the
-- table's own policy. The two-argument function of 0.6 asks the instance's
-- settings. False for a table the caller may not SELECT, as publish_policy is
-- NULL. VOLATILE: it reads the clock at each call, as the worker does.
CREATE FUNCTION lakehouse.publication_due(
    target regclass, oldest_staged_at timestamptz, pending_bytes bigint)
RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_lakehouse_publication_due_for'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.publication_due(regclass, timestamptz, bigint) IS
    'module 04c: the publisher worker''s due rule (age or size) for a table''s pending work, under that table''s policy; false for NULL input and for a table the caller may not SELECT';

-- The view of 0.6, with the table's own policy: `due` follows it, and four
-- columns at the end say what applies. A table with no max_delay waits for
-- its size however old its rows get; oldest_age shows how long that is.
CREATE OR REPLACE VIEW lakehouse.publication_status WITH (security_barrier) AS
SELECT c.oid::regclass AS relation,
       lakehouse.table_auto_publish(c.oid::regclass) AS auto_publish,
       coalesce(p.pending_segments, 0) AS pending_segments,
       coalesce(p.pending_rows, 0) AS pending_rows,
       coalesce(p.pending_bytes, 0) AS pending_bytes,
       p.oldest_staged_at,
       clock_timestamp() - p.oldest_staged_at AS oldest_age,
       lakehouse.publication_due(c.oid::regclass, p.oldest_staged_at, p.pending_bytes) AS due,
       s.last_attempt_at,
       s.last_success_at,
       coalesce(s.consecutive_failures, 0) AS consecutive_failures,
       s.last_error_sqlstate,
       s.last_error,
       lakehouse.publisher_retry_after(s.last_attempt_at, s.consecutive_failures)
           AS retry_after,
       y.max_delay,
       y.max_delay_source,
       y.target_bytes,
       y.target_bytes_source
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
  LEFT JOIN LATERAL lakehouse.publish_policy(c.oid::regclass) y ON true
 WHERE (p.relid IS NOT NULL OR s.relid IS NOT NULL)
   AND has_table_privilege(c.oid, 'SELECT');
