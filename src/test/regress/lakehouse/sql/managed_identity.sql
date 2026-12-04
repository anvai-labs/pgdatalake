-- Spec 22 Slice 1 (follow-ups): checkAsUser role admission for managed reads.
--
-- The FDW face resolves credentials through the effective (checkAsUser) role,
-- so a definer's-rights view over a foreign table admits with the VIEW
-- OWNER's USER MAPPING (postgres_fdw precedent).  Managed tables must do the
-- same: an executor-owned context carries the role core checked per RTE at
-- ExecutorStart, and scan admission resolves credentials as that role.

CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER ident_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER ident_srv OPTIONS (token 'owner-token');
CREATE TABLE ident_t (id int, grp text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ident_t', 'ns.ident_t', 'ident_srv');

CREATE ROLE ident_reader NOLOGIN;
CREATE ROLE ident_peer NOLOGIN;
GRANT USAGE ON SCHEMA public TO ident_reader, ident_peer;
-- ident_peer HAS a mapping (so a plain scan works), ident_reader does not.
CREATE USER MAPPING FOR ident_peer SERVER ident_srv OPTIONS (token 'peer-token');

INSERT INTO ident_t VALUES (1, 'a'), (2, 'b');

-- Owner: plain scan and definer view both fine.
SELECT count(*) AS owner_direct FROM ident_t;
CREATE VIEW ident_v AS SELECT * FROM ident_t;
CREATE VIEW ident_v_inv WITH (security_invoker = true) AS SELECT * FROM ident_t;
GRANT SELECT ON ident_v, ident_v_inv TO ident_reader, ident_peer;

-- A role with its own mapping reads directly and through both views.
SET ROLE ident_peer;
SELECT count(*) AS peer_direct FROM ident_t;
SELECT count(*) AS peer_definer_view FROM ident_v;
SELECT count(*) AS peer_invoker_view FROM ident_v_inv;
RESET ROLE;

-- A role WITHOUT a mapping:
--  * direct scan        -> core-FDW-equivalent refusal (no mapping for itself)
--  * definer view       -> admitted as the VIEW OWNER (has a mapping): works
--  * security_invoker   -> back to the invoker: refused
SET ROLE ident_reader;
-- (expected here: "permission denied for table" — the managed_count function
-- oid is already cached in this backend.  In a fresh backend a grantee with
-- SELECT but no USAGE on schema lakehouse would instead hit the planner's
-- by-name lookup of lakehouse.managed_count and see "permission denied for
-- schema lakehouse" — a pre-existing gap in the COUNT rewrite, not this
-- test's subject; what matters here is that no definer-view identity leaks.)
SELECT count(*) AS reader_direct FROM ident_t;
SELECT count(*) AS reader_definer_view FROM ident_v;
SELECT count(*) AS reader_invoker_view FROM ident_v_inv;
RESET ROLE;

-- The same identity must drive the managed COUNT(*) shortcut.
SET ROLE ident_reader;
SELECT count(*) FROM ident_v;
RESET ROLE;

-- Identity is scoped to the EXECUTING statement, never to another open
-- portal: a definer view of ident_t that is merely OPEN as a cursor must
-- not lend its owner identity to a later direct scan or count of the table.
CREATE VIEW ident_v_filtered AS SELECT * FROM ident_t WHERE id < 2;
GRANT SELECT ON ident_v_filtered TO ident_reader;
SET ROLE ident_reader;
BEGIN;
DECLARE cv CURSOR FOR SELECT * FROM ident_v_filtered;
FETCH 1 FROM cv;
SELECT count(*) AS leaked_count FROM ident_t;
CLOSE cv;
ROLLBACK;
RESET ROLE;

-- One managed table reached through TWO definer's-rights views with different
-- owners in a single statement: the TableAM scan cannot know which RTE it
-- serves, so admitting with either owner's identity would be the FDW-parity
-- gap.  Refuse loudly instead (the FDW face serves each RTE with its own
-- owner).  Single-view statements keep working.
CREATE ROLE ident_o2 NOLOGIN;
GRANT ident_reader TO ident_o2;
CREATE USER MAPPING FOR ident_o2 SERVER ident_srv OPTIONS (token 'o2-token');
GRANT SELECT ON ident_t TO ident_o2;
CREATE VIEW ident_v_o2 AS SELECT * FROM ident_t;
ALTER VIEW ident_v_o2 OWNER TO ident_o2;
GRANT SELECT ON ident_v_o2 TO ident_peer;
SELECT count(*) FROM ident_v;            -- owner view alone: fine
SET ROLE ident_peer;
SELECT count(*) FROM ident_v_o2;         -- second owner alone: fine
SELECT count(*) FROM ident_v_o2 a JOIN ident_v b ON a.id = b.id;  -- two owners: refused
RESET ROLE;

-- Estate lifetime: closing an older cursor while a newer one stays open,
-- then resolving identity, must not touch freed memory (crash regression:
-- frames are keyed by EState and unlinked position-independently).
BEGIN;
DECLARE c1 CURSOR FOR SELECT * FROM ident_t;
DECLARE c2 CURSOR FOR SELECT * FROM ident_t;
CLOSE c1;
SELECT count(*) AS after_older_cursor_closed FROM ident_t;
CLOSE c2;
COMMIT;

-- Staged writes through a definer view are not in scope (views are read-only
-- here); the read path above is the contract under test.

-- Teardown (dependents first; the regress database is shared).
REVOKE SELECT ON ident_v_filtered FROM ident_reader;
DROP VIEW ident_v_o2;
DROP VIEW ident_v_filtered;
DROP VIEW ident_v_inv;
DROP VIEW ident_v;
REVOKE ALL ON ident_t FROM PUBLIC;
DROP TABLE ident_t;
DROP USER MAPPING FOR ident_peer SERVER ident_srv;
DROP USER MAPPING FOR ident_o2 SERVER ident_srv;
REVOKE USAGE ON SCHEMA public FROM ident_peer, ident_reader;
REVOKE SELECT ON ident_t FROM ident_o2;
DROP ROLE ident_o2;
DROP ROLE ident_peer;
DROP ROLE ident_reader;
DROP USER MAPPING FOR CURRENT_USER SERVER ident_srv;
DROP SERVER ident_srv;
