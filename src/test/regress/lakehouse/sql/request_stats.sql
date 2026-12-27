-- Reader request ledger (specs/lakehouse/23-reader-reuse.md §2): the catalog
-- requests a reader issues, by purpose, as one jsonb object per backend.
-- jsonb so a later counter needs no composite-type change. Object-store
-- operations stay in lakehouse.origin_stats(), except the validator's
-- counters of stored metadata (§6, spec 21 §6.4): validate_gets,
-- validated_reuses, invalidated_discards, auth_failures and
-- validations_skipped, and data_checks_skipped, which live here. This file pins the SQL surface; counting itself is pinned by the
-- Rust ledger test and by the reader-reuse drill against a wire recorder.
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

-- An operator diagnostic. The check asks about PUBLIC, the role every other
-- role is a member of, so the file needs no role of its own in the database
-- this suite shares. `version` is the control that the check is not vacuous.
SELECT has_function_privilege('public', 'lakehouse.request_stats()', 'EXECUTE') AS public_may_read;
SELECT has_function_privilege('public', 'lakehouse.request_stats_reset()', 'EXECUTE') AS public_may_reset;
SELECT has_function_privilege('public', 'lakehouse.version()', 'EXECUTE') AS public_may_read_version;
SELECT has_function_privilege('lakehouse.request_stats()', 'EXECUTE') AS operator_may_read;

-- A statement's scope ends with the statement. A cursor's stays from DECLARE
-- to CLOSE: it is the one live scope other statements see, and a DO block,
-- which is no executor statement, sees it too. A statement that failed inside
-- a savepoint never reaches its executor's end and leaves no scope behind.
SELECT lakehouse.request_stats()->>'read_scopes' AS between_statements;
BEGIN;
DECLARE rs_cur CURSOR FOR SELECT generate_series(1, 3);
SELECT lakehouse.request_stats()->>'read_scopes' AS cursor_open;
DO $$ BEGIN RAISE NOTICE 'from a DO block: %', lakehouse.request_stats()->>'read_scopes'; END $$;
SAVEPOINT rs_s;
SELECT 1 / 0;
ROLLBACK TO SAVEPOINT rs_s;
SELECT lakehouse.request_stats()->>'read_scopes' AS after_a_failed_statement;
FETCH 1 IN rs_cur;
SELECT lakehouse.request_stats()->>'read_scopes' AS after_a_fetch;
CLOSE rs_cur;
COMMIT;
SELECT lakehouse.request_stats()->>'read_scopes' AS cursor_closed;
