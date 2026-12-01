-- 1.26: provider-origin attribution counters (spec 15 §6.3a step 1).
-- True provider-side request/byte totals by origin, counted above the
-- block cache: HEADs (parquet opens), whole-object GETs (metadata),
-- ranged GETs (data), bounded streams (reconciliation). Statement
-- attribution: reset before, snapshot after.

CREATE TYPE lakehouse.origin_stats AS (
	head_gets bigint,
	whole_gets bigint,
	whole_bytes bigint,
	range_gets bigint,
	range_bytes bigint,
	stream_gets bigint,
	stream_bytes bigint
);

CREATE FUNCTION lakehouse.origin_stats()
RETURNS lakehouse.origin_stats
AS 'MODULE_PATHNAME', 'pg_lakehouse_origin_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.origin_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_origin_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
