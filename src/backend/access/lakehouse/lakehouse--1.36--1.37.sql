-- 1.37: the dynamic planner statistics provider (spec 19 §6.5, stats
-- tiering). lakehouse.stats_source selects where a lakehouse foreign table's
-- planner statistics come from: 'recorded' (pg_statistic as ANALYZE wrote it,
-- no request while planning) or 'dynamic' (the snapshot's manifest metrics,
-- falling back to recorded statistics for what they cannot supply).
-- The GUC is defined by the library itself.

-- What the provider sees for one foreign table: a row per attribute whose
-- field reported manifest metrics, with the bounds rendered through the
-- attribute's own output function.
-- SECURITY: like lakehouse.scan_files it reaches the table's origin with the
-- caller's options, so EXECUTE is revoked from PUBLIC.
CREATE FUNCTION lakehouse.column_stats_view(
    relid regclass)
RETURNS TABLE(attname text, atttypid oid, type_code int,
              record_count bigint, null_count bigint, value_count bigint,
              files bigint, files_with_counts bigint,
              files_with_null_counts bigint, files_with_bounds bigint,
              lower_bound text, upper_bound text)
AS 'MODULE_PATHNAME', 'pg_lakehouse_column_stats_view'
LANGUAGE C VOLATILE STRICT;

REVOKE EXECUTE ON FUNCTION lakehouse.column_stats_view(regclass) FROM PUBLIC;

COMMENT ON FUNCTION lakehouse.column_stats_view(regclass) IS
'manifest metrics of a lakehouse foreign table''s current snapshot, per attribute: what dynamic planner statistics are made of';
