-- FDW direct append, opt-in per table (module 05b): every refusal that
-- needs no catalog request.  The endpoint here is closed: a statement that
-- does reach the writer fails with 08000, so an 0A000 in this file proves
-- the refusal came before any request.
-- TDD anchors:
-- * OPTIONS (writable ...) is a Boolean, at home on foreign tables only
-- * a non-writable table keeps the read-only refusal (T6): 0A000 "cannot
--   insert into foreign table"; UPDATE/DELETE/TRUNCATE/MERGE unchanged
-- * a writable table: a pin, ON CONFLICT, RETURNING a system column and an
--   unsupported cell value are refused before any request; a zero-row
--   INSERT opens nothing
-- like the tests before it in the list, this one owns the extension: it
-- is absent when the test starts and absent when the test ends
CREATE EXTENSION lakehouse;

CREATE FOREIGN DATA WRAPPER fw_w HANDLER lakehouse.lakehouse_fdw_handler
    VALIDATOR lakehouse.lakehouse_fdw_validator;
CREATE SERVER fw_srv FOREIGN DATA WRAPPER fw_w
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh',
             s3_endpoint 'http://127.0.0.1:9');
CREATE USER MAPPING FOR CURRENT_USER SERVER fw_srv
    OPTIONS (s3_access_key 'fw-test', s3_secret_key 'fw-test-secret');

-- the option's value and home
CREATE FOREIGN TABLE fw_ro (id bigint, label text) SERVER fw_srv
    OPTIONS (table 'ns.t');
CREATE FOREIGN TABLE fw_bad (id bigint) SERVER fw_srv
    OPTIONS (table 'ns.t', writable 'maybe');
CREATE SERVER fw_bad_srv FOREIGN DATA WRAPPER fw_w
    OPTIONS (endpoint 'http://127.0.0.1:9', writable 'true');
CREATE FOREIGN TABLE fw_rw (id bigint, label text) SERVER fw_srv
    OPTIONS (table 'ns.t', writable 'true');
CREATE FOREIGN TABLE fw_rw_false (id bigint) SERVER fw_srv
    OPTIONS (table 'ns.t', writable 'false');
SELECT ftoptions FROM pg_foreign_table WHERE ftrelid = 'fw_rw'::regclass;

-- a non-writable table: the read-only refusal, exactly as before the band
INSERT INTO fw_ro VALUES (1, 'a');
UPDATE fw_ro SET label = 'b' WHERE id = 1;
DELETE FROM fw_ro WHERE id = 1;
TRUNCATE fw_ro;
MERGE INTO fw_ro USING (SELECT 1 AS id) s ON fw_ro.id = s.id
    WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'm');
EXPLAIN INSERT INTO fw_ro VALUES (1, 'a');
-- writable 'false' reads as absent
INSERT INTO fw_rw_false VALUES (1);
-- a table without columns has nothing a direct insert can stage
CREATE FOREIGN TABLE fw_zero () SERVER fw_srv OPTIONS (table 'ns.t', writable 'true');
INSERT INTO fw_zero DEFAULT VALUES;

-- a view over a non-writable table is refused at executor start, same SQLSTATE
CREATE VIEW fw_v_ro AS SELECT * FROM fw_ro;
INSERT INTO fw_v_ro VALUES (1, 'a');

-- the catalog reports the wrapper's INSERT support, not the table's opt-in
SELECT relname, pg_relation_is_updatable(oid, true) AS upd
FROM pg_class WHERE relname IN ('fw_ro', 'fw_rw') ORDER BY relname;

-- a writable table: refusals before any request
CREATE FOREIGN TABLE fw_pin (id bigint, label text) SERVER fw_srv
    OPTIONS (table 'ns.t', writable 'true', snapshot_id '5');
INSERT INTO fw_pin VALUES (1, 'a');
CREATE VIEW fw_v_pin AS SELECT * FROM fw_pin;
INSERT INTO fw_v_pin VALUES (1, 'a');
INSERT INTO fw_rw VALUES (1, 'a') ON CONFLICT DO NOTHING;
INSERT INTO fw_rw VALUES (1, 'a') ON CONFLICT (id) DO NOTHING;
INSERT INTO fw_rw VALUES (1, 'a') RETURNING ctid;
INSERT INTO fw_rw VALUES (1, 'a') RETURNING xmin;
INSERT INTO fw_rw VALUES (1, 'a') RETURNING tableoid;
CREATE FOREIGN TABLE fw_json (id bigint, d json) SERVER fw_srv
    OPTIONS (table 'ns.t', writable 'true');
INSERT INTO fw_json VALUES (1, '{"a": 1}'::json);

-- a zero-row INSERT stages nothing and opens nothing: no request is made
BEGIN;
INSERT INTO fw_rw SELECT 1, 'a' WHERE false;
COMMIT;

-- a row does reach the writer: the closed endpoint is the 08000 refusal
BEGIN;
INSERT INTO fw_rw VALUES (1, 'a');
\set fw_state :SQLSTATE
ROLLBACK;
SELECT 'open:' || :'fw_state';

-- a value that is not a Boolean is refused the same way on INSERT and on
-- SELECT, with or without the wrapper validator
CREATE FOREIGN DATA WRAPPER fw_nv HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER fw_srv_nv FOREIGN DATA WRAPPER fw_nv
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh',
             s3_endpoint 'http://127.0.0.1:9');
CREATE USER MAPPING FOR CURRENT_USER SERVER fw_srv_nv
    OPTIONS (s3_access_key 'fw-test', s3_secret_key 'fw-test-secret');
CREATE FOREIGN TABLE fw_maybe (id bigint) SERVER fw_srv_nv
    OPTIONS (table 'ns.t', writable 'maybe');
INSERT INTO fw_maybe VALUES (1);
SELECT count(*) FROM fw_maybe;

-- the pin of a SOURCE relation is not a pin of the target
BEGIN;
INSERT INTO fw_rw SELECT id, label FROM fw_ro FOR VERSION AS OF 5;
\set fw_state :SQLSTATE
ROLLBACK;
SELECT 'source-pin:' || :'fw_state';

DROP VIEW fw_v_ro, fw_v_pin;
DROP FOREIGN TABLE fw_ro, fw_rw, fw_rw_false, fw_zero, fw_pin, fw_json, fw_maybe;
DROP USER MAPPING FOR CURRENT_USER SERVER fw_srv;
DROP SERVER fw_srv;
DROP FOREIGN DATA WRAPPER fw_w;
DROP USER MAPPING FOR CURRENT_USER SERVER fw_srv_nv;
DROP SERVER fw_srv_nv;
DROP FOREIGN DATA WRAPPER fw_nv;
DROP EXTENSION lakehouse;
