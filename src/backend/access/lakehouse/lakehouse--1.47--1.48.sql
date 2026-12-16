\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.48'" to load this file. \quit

-- ---------------------------------------------------------------------------
-- Memory plan M0 (specs/lakehouse/modules/21a-instance-ranges.md): tracked
-- memory of this backend's caches as one jsonb document — the block cache,
-- the metadata store, the private range cache and its private spool — with
-- charged bytes, entries and the cumulative copies, evictions, releases and
-- rejections. jsonb so a later counter needs no composite-type change.
-- Diagnostics only, never a policy input.
-- ---------------------------------------------------------------------------

CREATE FUNCTION lakehouse.cache_memory_stats()
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_memory_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
-- The document carries the owner's figures, which are shared: like
-- cache_delivery_stats(true), only an explicit grant reaches it.
REVOKE ALL ON FUNCTION lakehouse.cache_memory_stats() FROM PUBLIC;
