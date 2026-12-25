-- lakehouse extension for stock PostgreSQL, version 0.1-fdw: the install
-- script.
--
-- Pre-release, every experimental stock version (1.0-fdw through 1.5-fdw)
-- collapsed into one script (2026-12-17). The statements below are the chain
-- a fresh install of 1.5-fdw ran -- lakehouse--1.0-fdw.sql, then the five
-- upgrade scripts the package copied from the managed distribution's
-- 1.28--1.29, 1.43--1.44, 1.44--1.45, 1.45--1.46 and 1.46--1.47 -- in that
-- order, with only each file's psql guard removed, so 0.1-fdw creates exactly
-- the objects 1.5-fdw did.

\echo Use "CREATE EXTENSION lakehouse" to load this file. \quit

-- ===========================================================================
-- version 1.0-fdw: from lakehouse--1.0-fdw.sql
-- ===========================================================================
CREATE FUNCTION lakehouse.version() RETURNS text
AS 'MODULE_PATHNAME', 'pg_lakehouse_version'
LANGUAGE C STABLE PARALLEL SAFE;

CREATE FUNCTION lakehouse.lakehouse_fdw_validator(text[], oid) RETURNS void
AS 'MODULE_PATHNAME', 'lakehouse_fdw_validator'
LANGUAGE C STRICT;

CREATE FUNCTION lakehouse.lakehouse_fdw_handler() RETURNS fdw_handler
AS 'MODULE_PATHNAME', 'lakehouse_fdw_handler'
LANGUAGE C;

CREATE FOREIGN DATA WRAPPER lakehouse_fdw
    HANDLER lakehouse.lakehouse_fdw_handler
    VALIDATOR lakehouse.lakehouse_fdw_validator;

-- ===========================================================================
-- version 1.1-fdw: from lakehouse--1.28--1.29.sql
-- ===========================================================================
-- Opt-in shadow diagnostics. The helper consumes caller-supplied numbers only.
CREATE FUNCTION lakehouse.shadow_integer_join_sample(text)
RETURNS double precision
AS 'MODULE_PATHNAME', 'pg_lakehouse_shadow_integer_join'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

-- Use only column statistics visible to the caller through PostgreSQL's
-- security-barrier view. The operator supplies the authorized build domain.
CREATE FUNCTION lakehouse.shadow_integer_join_rows(
    fact regclass, key_column name, build_keys bigint[])
RETURNS double precision
LANGUAGE SQL STABLE STRICT SECURITY INVOKER PARALLEL SAFE
BEGIN ATOMIC
    SELECT CASE WHEN a.atttypid IN ('pg_catalog.int2'::pg_catalog.regtype,
                                    'pg_catalog.int4'::pg_catalog.regtype,
                                    'pg_catalog.int8'::pg_catalog.regtype)
                     AND pg_catalog.cardinality(build_keys) <= 4096
                     AND coalesce(pg_catalog.array_ndims(build_keys), 1) = 1
                THEN lakehouse.shadow_integer_join_sample(pg_catalog.json_build_object(
                     'fact_rows', c.reltuples::double precision,
                     'null_fraction', s.null_frac,
                     'common_keys', coalesce(s.most_common_vals::text::bigint[], '{}'::bigint[]),
                     'common_frequencies', coalesce(s.most_common_freqs, '{}'::real[]),
                     'histogram', coalesce(s.histogram_bounds::text::bigint[], '{}'::bigint[]),
                     'build_keys', build_keys)::text)
           END
      FROM pg_catalog.pg_class AS c
      JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
      JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
      JOIN pg_catalog.pg_stats AS s ON s.schemaname = n.nspname AND s.tablename = c.relname
                                   AND s.attname = a.attname AND NOT s.inherited
     WHERE c.oid = fact AND NOT c.relhassubclass AND a.attname = key_column AND a.attnum > 0 AND NOT a.attisdropped;
END;

-- Align executor totals with the planner's per-loop estimate. A node that
-- never ran has unknown actual cardinality. Older events carry no plan rows.
CREATE FUNCTION lakehouse.shadow_plan_nodes(event jsonb)
RETURNS TABLE (node_id integer, kind text, outer_node integer, inner_node integer,
               estimated_rows_per_loop double precision, actual_rows_per_loop double precision,
               actual_loops double precision)
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
BEGIN ATOMIC
    SELECT n.node, n.kind, n.outer_node, n.inner_node, n.estimated_rows_per_loop,
           n.actual_rows / nullif(n.actual_loops, 0), n.actual_loops
      FROM pg_catalog.jsonb_to_recordset(
           CASE WHEN event @> '{"v":1,"coverage":{"parallel_plan":false},"plan_rows_truncated":false}'::jsonb
                  AND pg_catalog.jsonb_typeof(event->'plan_rows') = 'array'
                THEN event->'plan_rows' ELSE '[]'::jsonb END)
           AS n(node integer, kind text, outer_node integer, inner_node integer,
                estimated_rows_per_loop double precision, actual_rows double precision,
                actual_loops double precision);
END;

-- The host supplies a certified single-pass scope and bounded samples.
CREATE FUNCTION lakehouse.shadow_full_pass_io(
    history text, OUT matching_samples integer, OUT logical_requests bigint, OUT body_bytes bigint)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_lakehouse_shadow_full_pass'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

-- ===========================================================================
-- version 1.2-fdw: from lakehouse--1.43--1.44.sql
-- ===========================================================================
-- Also installed as the stock 1.1-fdw to 1.2-fdw update.
CREATE FUNCTION lakehouse.data_files(relation regclass, snapshot_id bigint DEFAULT NULL)
RETURNS TABLE(snapshot_id_resolved bigint, file_path text, record_count bigint,
              file_size_in_bytes bigint)
AS 'MODULE_PATHNAME', 'pg_lakehouse_data_files'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.table_health(relation regclass, snapshot_id bigint DEFAULT NULL)
RETURNS TABLE(snapshot_id_resolved bigint, target_bytes bigint, file_count bigint,
              total_bytes numeric, small_files bigint, small_file_ratio numeric)
AS 'MODULE_PATHNAME', 'pg_lakehouse_table_health'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

REVOKE EXECUTE ON FUNCTION lakehouse.data_files(regclass,bigint),
    lakehouse.table_health(regclass,bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.data_files(regclass,bigint) IS
    'Live data files at the selected Iceberg snapshot. Record counts precede delete application and exclude local overlays.';
COMMENT ON FUNCTION lakehouse.table_health(regclass,bigint) IS
    'Snapshot file counts and bytes. A small file occupies strictly less than a quarter of the configured target.';

-- ===========================================================================
-- version 1.3-fdw: from lakehouse--1.44--1.45.sql
-- ===========================================================================
-- Also installed as the stock 1.2-fdw to 1.3-fdw update.
CREATE FUNCTION lakehouse.rewrite_data_files(
    relation regclass, snapshot_id bigint, target_size text DEFAULT NULL,
    min_input_files integer DEFAULT 3, min_input_bytes bigint DEFAULT 0,
    max_input_file_bytes bigint DEFAULT NULL, strategy text DEFAULT 'binpack',
    dry_run boolean DEFAULT true, exact boolean DEFAULT false)
RETURNS TABLE(operation_id text, source_snapshot bigint, new_snapshot bigint,
              files_in bigint, bytes_in numeric, files_out bigint, bytes_out numeric,
              output_is_estimate boolean, status text)
AS 'MODULE_PATHNAME', 'pg_lakehouse_rewrite_data_files'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE
SET search_path = pg_catalog, pg_temp;

REVOKE EXECUTE ON FUNCTION lakehouse.rewrite_data_files(
    regclass,bigint,text,integer,bigint,bigint,text,boolean,boolean) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.rewrite_data_files(
    regclass,bigint,text,integer,bigint,bigint,text,boolean,boolean) IS
    'Plan or execute a pinned Iceberg binpack as owner. Invoke in a standalone SELECT. Defaults to a metadata dry run.';

-- ===========================================================================
-- version 1.4-fdw: from lakehouse--1.45--1.46.sql
-- ===========================================================================
-- Monotonic logical range delivery, separate from provider origin operations.
CREATE FUNCTION lakehouse.cache_delivery_stats(server_wide boolean DEFAULT false)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_delivery_stats'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.cache_delivery_stats(boolean) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.cache_delivery_stats(boolean) IS
'Range delivery v1. False covers this backend, true includes all backends since server initialization. Difference snapshots on an isolated instance.';

-- ===========================================================================
-- version 1.5-fdw: from lakehouse--1.46--1.47.sql
-- ===========================================================================
-- Explicit maintenance for UUID-bound foreign tables with a fixed snapshot.
CREATE FUNCTION lakehouse.refresh_distinct(target regclass, key_columns text[], max_file_mib integer)
RETURNS TABLE(column_name text, snapshot_id bigint, files_read bigint, live_rows bigint,
              nonnull_rows bigint, distinct_estimate bigint, exact boolean)
AS 'MODULE_PATHNAME', 'pg_lakehouse_refresh_distinct'
LANGUAGE C STRICT VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) IS
'After ANALYZE, refresh distinct estimates for 1 to 8 integer keys over every live row of a UUID-pinned foreign table. The size limit covers all active data files in MiB. A later ANALYZE replaces these estimates.';
