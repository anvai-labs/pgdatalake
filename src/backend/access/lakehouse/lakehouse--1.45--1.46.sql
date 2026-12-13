-- Monotonic logical range delivery, separate from provider origin operations.
CREATE FUNCTION lakehouse.cache_delivery_stats(server_wide boolean DEFAULT false)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_delivery_stats'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.cache_delivery_stats(boolean) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.cache_delivery_stats(boolean) IS
'Range delivery v1. False covers this backend, true includes all backends since server initialization. Difference snapshots on an isolated instance.';
