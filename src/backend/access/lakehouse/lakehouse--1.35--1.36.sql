-- 1.36: instance-wide DSM provider-origin storage counters across all backends
-- and Gather parallel workers (spec 22 follow-up / spec 23 §2).
-- Per-backend lakehouse.origin_stats() undercounts parallel workers because
-- workers run in separate processes; server_origin_stats() sums monotonic
-- StorageIo lifetime deltas flushed into a named DSM segment on scan end,
-- statement end, worker/backend exit, and before each snapshot or reset.

CREATE FUNCTION lakehouse.server_origin_stats()
RETURNS lakehouse.origin_stats
AS 'MODULE_PATHNAME', 'pg_lakehouse_server_origin_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.server_origin_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_server_origin_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.server_origin_stats() FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.server_origin_stats_reset() FROM PUBLIC;
