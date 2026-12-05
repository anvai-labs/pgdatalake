-- 1.31: the reader request ledger (specs/lakehouse/23-reader-reuse.md §0).
-- Catalog requests by purpose, per backend, counted when the exchange
-- completes whatever its status. Object-store operations stay in
-- lakehouse.origin_stats(). jsonb so a later counter needs no type change.
-- An operator diagnostic: reset before a statement and read after it in the
-- same backend.

CREATE FUNCTION lakehouse.request_stats()
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_request_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.request_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_request_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.request_stats() FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.request_stats_reset() FROM PUBLIC;
