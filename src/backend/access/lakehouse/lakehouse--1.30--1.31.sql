-- 1.31: the reader request ledger (specs/lakehouse/23-reader-reuse.md §2).
-- The catalog requests the client sends, by purpose and per backend,
-- counted once the exchange completes whatever its status; a same-origin
-- redirect the client follows is one request, and token-endpoint and commit
-- requests are not counted. Object-store operations stay in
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
