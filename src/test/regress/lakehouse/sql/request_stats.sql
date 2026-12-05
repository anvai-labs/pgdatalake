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
CREATE FOREIGN DATA WRAPPER reqstats_wrapper HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER reqstats_server FOREIGN DATA WRAPPER reqstats_wrapper
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh',
             s3_endpoint 'http://s3:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER reqstats_server
    OPTIONS (s3_access_key 'key', s3_secret_key 'secret');
CREATE FOREIGN TABLE reqstats_ft (id bigint) SERVER reqstats_server
    OPTIONS (table 'analytics.events');
DO $$
BEGIN
    BEGIN
        PERFORM * FROM reqstats_ft;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'caught sqlstate=%', SQLSTATE;
    END;
END $$;
SELECT lakehouse.request_stats();
DROP FOREIGN TABLE reqstats_ft;
DROP USER MAPPING FOR CURRENT_USER SERVER reqstats_server;
DROP SERVER reqstats_server;
DROP FOREIGN DATA WRAPPER reqstats_wrapper;

-- The reset moves the baseline of a per-backend ledger.
SELECT lakehouse.request_stats_reset();
SELECT lakehouse.request_stats();

-- An operator diagnostic: a role may reach the schema and still not read or
-- reset the ledger.
CREATE ROLE reqstats_reader NOLOGIN;
GRANT USAGE ON SCHEMA lakehouse TO reqstats_reader;
SET ROLE reqstats_reader;
SELECT has_function_privilege('lakehouse.request_stats()', 'EXECUTE') AS reader_may_read;
SELECT has_function_privilege('lakehouse.request_stats_reset()', 'EXECUTE') AS reader_may_reset;
RESET ROLE;
REVOKE USAGE ON SCHEMA lakehouse FROM reqstats_reader;
DROP ROLE reqstats_reader;
SELECT has_function_privilege('lakehouse.request_stats()', 'EXECUTE') AS operator_may_read;
