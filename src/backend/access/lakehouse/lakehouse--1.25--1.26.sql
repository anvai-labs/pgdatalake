-- 1.26: provider-origin attribution counters (spec 15 §6.3a step 1).
-- Backend-local logical operation and byte counters for StorageIo.
-- Bounded streams count attempts and consumed bytes. REST catalog calls
-- bypass StorageIo and need separate measurement.
-- Use an independent recorder for HTTP attempts. For a serial statement,
-- reset before execution and read the counters afterward in the same backend.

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
