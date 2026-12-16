-- Explicit maintenance for UUID-bound foreign tables with a fixed snapshot.
CREATE FUNCTION lakehouse.refresh_distinct(target regclass, key_columns text[], max_file_mib integer)
RETURNS TABLE(column_name text, snapshot_id bigint, files_read bigint, live_rows bigint,
              nonnull_rows bigint, distinct_estimate bigint, exact boolean)
AS 'MODULE_PATHNAME', 'pg_lakehouse_refresh_distinct'
LANGUAGE C STRICT VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) IS
'After ANALYZE, refresh distinct estimates for 1 to 8 integer keys over every live row of a UUID-pinned foreign table. The size limit covers all active data files in MiB. A later ANALYZE replaces these estimates.';
