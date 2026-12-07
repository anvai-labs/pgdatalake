-- Managed COUNT(*) for a grantee: the planner rewrite used to resolve
-- lakehouse.managed_count(oid) through the parser's name resolution, which
-- checks USAGE on the extension's schema as the CURRENT role.  A grantee
-- with SELECT on the table and nothing on schema lakehouse therefore saw
-- "permission denied for schema lakehouse" for a plain count(*); for a
-- capture-bound table the swallowed lookup fell back to the ordinary
-- aggregate over the bound scan -- the file read the cut count exists to
-- avoid, and the bound gate's 0A000 wherever that scan is refused
-- (managed-cut-sql-check.py pins the cut side).  The rewrite is an internal
-- optimization: it must cost the caller nothing beyond what the statement
-- itself needs (SELECT on the table, re-checked inside managed_count() as
-- the caller).
--
-- This file is the grantee's count in a backend that has NOT resolved the
-- function yet: no count(*) precedes it as the owner, so the lookup runs as
-- the grantee (managed_identity.sql runs in a backend where the owner's
-- earlier count already cached the function OID).

CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER mc_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER mc_srv OPTIONS (token 'owner-token');
CREATE TABLE mc_t (id int, grp text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('mc_t', 'ns.mc_t', 'mc_srv');
INSERT INTO mc_t VALUES (1, 'a'), (2, 'b');

CREATE ROLE mc_reader NOLOGIN;
CREATE ROLE mc_noselect NOLOGIN;
GRANT USAGE ON SCHEMA public TO mc_reader, mc_noselect;
GRANT SELECT ON mc_t TO mc_reader;
-- deliberately no USAGE on schema lakehouse for either role
SELECT has_schema_privilege('mc_reader', 'lakehouse', 'USAGE') AS reader_schema_usage,
       has_table_privilege('mc_reader', 'mc_t', 'SELECT') AS reader_select,
       has_schema_privilege('mc_noselect', 'lakehouse', 'USAGE') AS noselect_schema_usage,
       has_table_privilege('mc_noselect', 'mc_t', 'SELECT') AS noselect_select;

-- The grantee's count answers exactly as the owner's would.
SET ROLE mc_reader;
SELECT count(*) AS grantee_count FROM mc_t;
RESET ROLE;

-- A second count in the same backend reuses the resolved function.
SET ROLE mc_reader;
SELECT count(*) AS grantee_count_again FROM mc_t;
RESET ROLE;

-- Negative control: a role WITHOUT SELECT is refused for the TABLE -- the
-- heap semantics count(*) has everywhere else -- never for the extension's
-- schema.
SET ROLE mc_noselect;
SELECT count(*) FROM mc_t;
RESET ROLE;

-- Teardown (dependents first; the regress database is shared).
REVOKE SELECT ON mc_t FROM mc_reader;
REVOKE USAGE ON SCHEMA public FROM mc_reader, mc_noselect;
DROP TABLE mc_t;
DROP USER MAPPING FOR CURRENT_USER SERVER mc_srv;
DROP SERVER mc_srv;
DROP ROLE mc_reader;
DROP ROLE mc_noselect;
