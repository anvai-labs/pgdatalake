-- From 0.7 to 0.8 (2026-12-24): a read-only report of a table's orphan
-- candidates.
--
-- Module retention, step 2. Nothing is deleted here or by any function of
-- this version.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.8'" to load this file. \quit

-- The objects under a table's location that the table's metadata does not
-- reference and that were last modified more than `older_than` ago. For the
-- table's owner. It refuses the whole table instead of returning a partial
-- answer. A returned object is a candidate, not a proven orphan: an upload
-- that has not committed yet looks the same, and so does an object of
-- another table whose location lies under this one.
CREATE FUNCTION lakehouse.orphan_candidates(
    relation regclass,
    older_than interval DEFAULT '7 days',
    max_objects integer DEFAULT 100000)
RETURNS TABLE(file_path text, file_size_in_bytes bigint, last_modified timestamptz)
AS 'MODULE_PATHNAME', 'pg_lakehouse_orphan_candidates'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE;
REVOKE EXECUTE ON FUNCTION lakehouse.orphan_candidates(regclass,interval,integer) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.orphan_candidates(regclass,interval,integer) IS
    'module retention, step 2: objects under the table''s location that its metadata does not reference and that are older than older_than; read-only; candidates only: ownership of a listed object is not proved, and an upload that has not committed yet looks the same';
