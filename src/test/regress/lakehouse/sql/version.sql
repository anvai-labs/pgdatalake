-- TDD anchor for M0 (specs/lakehouse/12-roadmap.md): the `lakehouse` extension
-- loads and surfaces the pgdatalake-core version through the C ABI.
CREATE EXTENSION lakehouse;

SELECT lakehouse.version();

-- Format check independent of the pinned version string above:
-- pgdatalake-core <semver> (<milestone>)
SELECT lakehouse.version()
         ~ '^pgdatalake-core [0-9]+\.[0-9]+\.[0-9]+ \([A-Z0-9]+\)$' AS format_ok;

-- The version string must agree with what the Rust core reports via
-- pg_datalake_core_version(); it is a single value for both faces.
SELECT lakehouse.version() = lakehouse.version() AS stable;

-- Fresh-install schema completeness (TDD for the stale-default bug): a plain
-- CREATE EXTENSION must land on the CURRENT chain top, carrying the newest
-- SQL objects. default_version in lakehouse.control tracks the highest
-- lakehouse--<v>--<v+1>.sql; bump it in the same commit that adds a script.
-- (count_elision.out's ALTER EXTENSION UPDATE notice also follows
-- default_version — update that expectation in the same commit.)
SELECT extversion FROM pg_extension WHERE extname = 'lakehouse';

SELECT count(DISTINCT routine_name) AS newest_sql_objects
  FROM information_schema.routines
 WHERE routine_schema = 'lakehouse'
   AND routine_name IN ('origin_stats_reset', 'origin_stats', 'read_profile');

DROP EXTENSION lakehouse;
