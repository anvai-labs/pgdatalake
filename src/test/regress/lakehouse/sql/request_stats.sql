-- Reader request ledger (specs/lakehouse/23-reader-reuse.md §0): the catalog
-- requests a reader issues, by purpose, as one jsonb object per backend.
-- jsonb so a later counter needs no composite-type change. Object-store
-- operations stay in lakehouse.origin_stats(). This file pins the SQL
-- surface; counting itself is pinned by the Rust ledger test and by the
-- reader-reuse drill against a wire recorder.
-- another test may have created it; force a library load into THIS
-- backend either way: extension GUCs register per backend at load time.
CREATE EXTENSION IF NOT EXISTS lakehouse;
SELECT lakehouse.version();

SELECT pg_typeof(lakehouse.request_stats());
SELECT lakehouse.request_stats();

-- Only a completed exchange counts. An unreachable catalog never answers, so
-- a walk that fails on config leaves the ledger untouched.
DO $$
BEGIN
    BEGIN
        PERFORM * FROM lakehouse.scan_files('http://127.0.0.1:9', 'wh', '',
                                            'analytics', 'events', '', 'key', 'secret');
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'caught sqlstate=%', SQLSTATE;
    END;
END $$;
SELECT lakehouse.request_stats();

-- The reset moves the baseline of a per-backend ledger.
SELECT lakehouse.request_stats_reset();
SELECT lakehouse.request_stats();

-- An operator diagnostic. This suite runs its files concurrently in one
-- database and one of them prints a relation OID, so this file creates no
-- catalog object: it checks PUBLIC, the role every other role is a member
-- of, and takes `version` as the control that the check is not vacuous.
SELECT has_function_privilege('public', 'lakehouse.request_stats()', 'EXECUTE') AS public_may_read;
SELECT has_function_privilege('public', 'lakehouse.request_stats_reset()', 'EXECUTE') AS public_may_reset;
SELECT has_function_privilege('public', 'lakehouse.version()', 'EXECUTE') AS public_may_read_version;
SELECT has_function_privilege('lakehouse.request_stats()', 'EXECUTE') AS operator_may_read;
