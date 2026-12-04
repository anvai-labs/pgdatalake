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
