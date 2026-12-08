-- Managed tables and the DDL that changes their columns.
--
-- A managed table's rows are positional under the columns the table had
-- when they were written: its ledger segments, and its files in the
-- catalog, whose schema is fixed when the remote table is created or
-- attached.  Before this test's slice every column change on a table with
-- staged rows lost rows silently, while count(*) kept answering from the
-- ledger: a rebuild (ALTER COLUMN TYPE) swapped in an empty table, ADD
-- COLUMN hid the rows written before it, DROP COLUMN hid the rows written
-- while the column existed.
CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER ddl_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER ddl_srv OPTIONS (token 'owner-token');
CREATE TABLE ddl_t (id int, grp int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_t', 'ns.ddl_t', 'ddl_srv');
INSERT INTO ddl_t VALUES (1, 10), (2, 20);

-- A rebuild is refused before any row moves: ALTER TABLE would copy the
-- table into a new one and swap it in, and the swap discards the rows --
-- from a plain statement and from under SPI (a DO block) alike.
ALTER TABLE ddl_t ALTER COLUMN grp TYPE text;
DO $$ BEGIN EXECUTE 'ALTER TABLE ddl_t ALTER COLUMN grp TYPE text'; END $$;
SELECT * FROM ddl_t ORDER BY id;

-- The layout is fixed once the table has an identity: ADD COLUMN would
-- leave every scan and the next publish failing on the files' schema, and
-- a RENAME would break every scan of a published table (the files carry
-- the column under its old name).  Both are refused, also through an
-- inheritance parent, because core applies the change to the children.
ALTER TABLE ddl_t ADD COLUMN d int;
ALTER TABLE ddl_t RENAME COLUMN grp TO g2;
CREATE TABLE ddl_parent (id int);
ALTER TABLE ddl_t INHERIT ddl_parent;
ALTER TABLE ddl_parent ADD COLUMN q int;
ALTER TABLE ddl_parent RENAME COLUMN id TO pid;
ALTER TABLE ddl_t NO INHERIT ddl_parent;
DROP TABLE ddl_parent;
SELECT * FROM ddl_t ORDER BY id;

-- Other ALTER TABLE actions are untouched; a column or table that does not
-- exist is core's own IF EXISTS notice, not a refusal.
ALTER TABLE ddl_t ALTER COLUMN id SET DEFAULT 0;
ALTER TABLE ddl_t DROP COLUMN IF EXISTS nosuch;
ALTER TABLE ddl_t RENAME COLUMN nosuch TO other;
ALTER TABLE IF EXISTS ddl_nosuch RENAME COLUMN a TO b;
ALTER TABLE IF EXISTS ddl_nosuch ADD COLUMN c int;
ALTER TABLE ddl_t ADD COLUMN IF NOT EXISTS id int;
SELECT * FROM ddl_t ORDER BY id;

-- In a database without the extension the hook (loaded here as the preload
-- would) must leave column DDL on every other kind of relation exactly as
-- core has it -- heap tables, and views, sequences and partitioned tables,
-- whose access method is none (relam 0), which is also the extension's OID
-- where it is not installed.
\! createdb regression_lh_noext
\! psql -XqAt -d regression_lh_noext -c "LOAD 'lakehouse'; CREATE TABLE h (a int); CREATE TABLE pt (a int, b int) PARTITION BY RANGE (a); CREATE VIEW v AS SELECT a FROM h; CREATE SEQUENCE seq; ALTER TABLE pt ADD COLUMN c int; ALTER TABLE pt DROP COLUMN b; ALTER TABLE pt RENAME COLUMN a TO a2; ALTER TABLE pt SET ACCESS METHOD heap; ALTER TABLE v RENAME COLUMN a TO b; ALTER TABLE h ADD COLUMN IF NOT EXISTS a int; SELECT 'noext ddl ok';" 2>&1
\! dropdb regression_lh_noext

-- DROP COLUMN on rows that carry the column is refused ahead of the DDL
-- (the reader would have to fail every scan); the rows are intact.
ALTER TABLE ddl_t DROP COLUMN grp;
SELECT * FROM ddl_t ORDER BY id;

-- A role that does not own the table sees core's own refusal, as always.
CREATE ROLE ddl_other NOLOGIN;
SET ROLE ddl_other;
ALTER TABLE ddl_t DROP COLUMN grp;
ALTER TABLE ddl_t ADD COLUMN e int;
ALTER TABLE ddl_t RENAME COLUMN grp TO g2;
RESET ROLE;

-- Changing the access method of a managed table is refused in both
-- directions: the rebuild that carries it copies heap rows, and a managed
-- table has none to move.
ALTER TABLE ddl_t SET ACCESS METHOD heap;
CREATE TABLE ddl_heap (a int);
INSERT INTO ddl_heap VALUES (1);
ALTER TABLE ddl_heap SET ACCESS METHOD lakehouse;
SELECT * FROM ddl_heap;

-- A write and ADD COLUMN in one transaction: the DDL is refused there too.
BEGIN;
INSERT INTO ddl_t VALUES (3, 30);
ALTER TABLE ddl_t ADD COLUMN e int;
ROLLBACK;
SELECT count(*) AS after_rollback FROM ddl_t;

-- A type change core makes in place (binary-coercible) after a write in
-- the same transaction: the next write is refused before it touches the
-- pending rows, which keep the columns they were written with, and
-- rolling the DDL back restores them.
CREATE TABLE ddl_v (id int, v varchar(10)) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_v', 'ns.ddl_v', 'ddl_srv');
BEGIN;
INSERT INTO ddl_v VALUES (1, 'aa');
SAVEPOINT s;
ALTER TABLE ddl_v ALTER COLUMN v TYPE text;
INSERT INTO ddl_v VALUES (2, 'bb');
ROLLBACK TO s;
INSERT INTO ddl_v VALUES (3, 'cc');
COMMIT;
SELECT * FROM ddl_v ORDER BY id;

-- A segment that does not decode under the table's columns fails the scan
-- (it is never skipped), with the reason; count(*) still answers from the
-- ledger's row_count.
INSERT INTO lakehouse.lakehouse_delta_segments (seg_id, relid, payload, row_count)
    OVERRIDING SYSTEM VALUE VALUES (240001, 'ddl_t'::regclass, convert_to('[[9,90,9]]', 'UTF8'), 1);
SELECT * FROM ddl_t ORDER BY id;
SELECT count(*) AS with_bad_segment FROM ddl_t;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE seg_id = 240001;
SELECT count(*) AS after_bad_segment FROM ddl_t;

-- A segment written under an older layout (before these rules) reads with
-- NULL for the columns it lacks instead of vanishing.
CREATE TABLE ddl_p (id int, grp int, d int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_p', 'ns.ddl_p', 'ddl_srv');
INSERT INTO lakehouse.lakehouse_delta_segments (seg_id, relid, payload, row_count)
    OVERRIDING SYSTEM VALUE VALUES (240003, 'ddl_p'::regclass, convert_to('[[8,80]]', 'UTF8'), 1);
SELECT * FROM ddl_p;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE seg_id = 240003;

-- A table without an identity has no layout fixed yet: it may drop, add
-- and rename a column.  Attached and written, it is refused a rebuild like
-- any other (CLUSTER's rule).
CREATE TABLE ddl_e (id int, x int) USING lakehouse WITH (write_mode = 'staged');
ALTER TABLE ddl_e DROP COLUMN x;
ALTER TABLE ddl_e ADD COLUMN y int;
ALTER TABLE ddl_e RENAME COLUMN y TO z;
SELECT lakehouse.attach_table('ddl_e', 'ns.ddl_e', 'ddl_srv');
INSERT INTO ddl_e VALUES (1, 2);
SELECT * FROM ddl_e;
ALTER TABLE ddl_e ALTER COLUMN id TYPE bigint;

-- A heap table in the same database keeps its ordinary ALTER TABLE.
ALTER TABLE ddl_heap RENAME COLUMN a TO b;
ALTER TABLE ddl_heap ADD COLUMN c int;
ALTER TABLE ddl_heap ALTER COLUMN b TYPE bigint;
SELECT * FROM ddl_heap;

-- An event trigger that creates a managed table fires inside another
-- table's ALTER TABLE: that ALTER TABLE is not a rebuild of the created
-- table, and must succeed.
CREATE FUNCTION ddl_et_fn() RETURNS event_trigger
    AS $$
    BEGIN
        -- only inside another table's ALTER TABLE (not for this trigger's
        -- own creation)
        IF NOT EXISTS (SELECT 1 FROM pg_event_trigger_ddl_commands()
                       WHERE command_tag = 'ALTER TABLE') THEN
            RETURN;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'ddl_et_made') THEN
            CREATE TABLE ddl_et_made (id int) USING lakehouse WITH (write_mode = 'staged');
        END IF;
        IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'pg_temp_xyz') THEN
            CREATE TABLE pg_temp_xyz (id int) USING lakehouse WITH (write_mode = 'staged');
        END IF;
        -- 2^32 + the OID of the table the running ALTER TABLE locks: the
        -- numeric value exceeds an OID, so it is nobody's replacement
        IF NOT EXISTS (SELECT 1 FROM pg_class
                       WHERE relname = 'pg_temp_' || (4294967296::bigint +
                           (SELECT oid::bigint FROM pg_class WHERE relname = 'ddl_heap'))::text) THEN
            EXECUTE format('CREATE TABLE pg_temp_%s (id int) USING lakehouse WITH (write_mode = ''staged'')',
                           4294967296::bigint + (SELECT oid::bigint FROM pg_class WHERE relname = 'ddl_heap'));
        END IF;
    END $$
    LANGUAGE plpgsql;
CREATE EVENT TRIGGER ddl_et ON ddl_command_end EXECUTE FUNCTION ddl_et_fn();
ALTER TABLE ddl_heap ADD COLUMN d int;
DROP EVENT TRIGGER ddl_et;
DROP TABLE ddl_et_made;
DROP TABLE pg_temp_xyz;
DO $$ BEGIN
    EXECUTE format('DROP TABLE pg_temp_%s', 4294967296::bigint +
                   (SELECT oid::bigint FROM pg_class WHERE relname = 'ddl_heap'));
END $$;

-- An added column a managed child already has is core's merge (a NOTICE),
-- not a change to the child's layout; one it lacks is refused.
CREATE TABLE ddl_merge_p (id int, q int);
CREATE TABLE ddl_merge_c (id int, q int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_merge_c', 'ns.ddl_merge_c', 'ddl_srv');
ALTER TABLE ddl_merge_c INHERIT ddl_merge_p;
ALTER TABLE ddl_merge_p ADD COLUMN IF NOT EXISTS q int;
ALTER TABLE ddl_merge_p ADD COLUMN newq int;
ALTER TABLE ddl_merge_c NO INHERIT ddl_merge_p;

-- Setting the access method a table already uses is core's no-op (by
-- name or as DEFAULT), and a name that resolves to no table access method
-- is core's own error.
ALTER TABLE ddl_t SET ACCESS METHOD lakehouse;
ALTER TABLE ddl_t SET ACCESS METHOD ddl_nosuch_am;
ALTER TABLE ddl_t SET ACCESS METHOD btree;
CREATE VIEW ddl_view AS SELECT 1 AS a;
CREATE SEQUENCE ddl_seq;
ALTER TABLE ddl_view SET ACCESS METHOD btree;
ALTER TABLE ddl_seq SET ACCESS METHOD btree;
SET default_table_access_method = 'lakehouse';
ALTER TABLE ddl_t SET ACCESS METHOD DEFAULT;
SET default_table_access_method = 'heap';
ALTER TABLE ddl_t SET ACCESS METHOD DEFAULT;
RESET default_table_access_method;
SELECT * FROM ddl_t ORDER BY id;

-- A managed partitioned table: core would change its catalogued method
-- alone (no storage), and the hierarchy would mix methods; refused with
-- that reason.  A column change through it reaches the managed partition.
CREATE TABLE ddl_mp (id int, g int) PARTITION BY RANGE (id) USING lakehouse;
CREATE TABLE ddl_mp1 PARTITION OF ddl_mp FOR VALUES FROM (0) TO (100)
    USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_mp1', 'ns.ddl_mp1', 'ddl_srv');
INSERT INTO ddl_mp1 VALUES (1, 10);
ALTER TABLE ddl_mp SET ACCESS METHOD heap;
ALTER TABLE ddl_mp ADD COLUMN h int;
SELECT * FROM ddl_mp1 ORDER BY id;

-- Validation scans (SET NOT NULL, VALIDATE CONSTRAINT, ATTACH PARTITION's
-- constraint check) run their scan loop in the per-tuple memory context:
-- the scan's formed tuple must live in the slot's context, or the second
-- row died with "pfree called with invalid pointer".
ALTER TABLE ddl_t ALTER COLUMN grp SET NOT NULL;
ALTER TABLE ddl_t ADD CONSTRAINT ddl_pos CHECK (grp > 0) NOT VALID;
ALTER TABLE ddl_t VALIDATE CONSTRAINT ddl_pos;
CREATE TABLE ddl_mp2 (id int, grp int) PARTITION BY RANGE (id) USING lakehouse;
ALTER TABLE ddl_mp2 ATTACH PARTITION ddl_t FOR VALUES FROM (0) TO (100);
ALTER TABLE ddl_mp2 DETACH PARTITION ddl_t;
DROP TABLE ddl_mp2;
SELECT * FROM ddl_t ORDER BY id;

-- Once the layout is fixed, re-pointing the identity keys is refused
-- (reloptions win over the attach row, so the next scan would project
-- another table's files by these columns).  Other reloptions, write_mode
-- included (spec 15 R2: the table's mode decides which rows a scan
-- serves), and a table without an identity taking one are untouched.
ALTER TABLE ddl_t SET (table = 'ns.other');
ALTER TABLE ddl_t RESET (table);
ALTER TABLE ddl_t SET (endpoint = 'http://127.0.0.1:10');
ALTER TABLE ddl_t RESET (auto_publish);
CREATE TABLE ddl_r (id int) USING lakehouse WITH (write_mode = 'staged');
ALTER TABLE ddl_r SET (table = 'ns.ddl_r', endpoint = 'http://127.0.0.1:9');
SELECT lakehouse.attach_table('ddl_r', 'ns.ddl_r', 'ddl_srv');
-- A table whose identity is its reloptions: the same value, as stored, is
-- no change (the comparison sees the stored text, not the namespace
-- split); a dotless form of that value names another table and is a
-- re-point; a value that is not a string is a change too (never a crash);
-- a valueless SET is core's "name=true" and is refused as a change.
CREATE TABLE ddl_k (id int) USING lakehouse
    WITH (table = 'ns.ddl_k', endpoint = 'http://127.0.0.1:9', write_mode = 'staged');
INSERT INTO ddl_k VALUES (1);
ALTER TABLE ddl_k SET (table = 'ns.ddl_k');
ALTER TABLE ddl_k SET (table = 'ddl_k');
ALTER TABLE ddl_k SET (endpoint = 'http://127.0.0.1:9');
ALTER TABLE ddl_k SET (endpoint = 'http://127.0.0.1:10');
ALTER TABLE ddl_k SET (table = 42);
ALTER TABLE ddl_k SET (table);
ALTER TABLE ddl_t SET (table = 'ns.ddl_t');
SELECT * FROM ddl_k;
-- The identity is four keys: warehouse and s3_endpoint name the files as
-- surely as table and endpoint do, and are refused on the same rule.
CREATE TABLE ddl_w (id int) USING lakehouse WITH (table = 'ns.ddl_w', endpoint = 'http://127.0.0.1:9',
    warehouse = 'smoke', s3_endpoint = 'http://127.0.0.1:9000', write_mode = 'staged');
INSERT INTO ddl_w VALUES (1);
ALTER TABLE ddl_w SET (warehouse = 'smoke');
ALTER TABLE ddl_w SET (warehouse = 'drift');
ALTER TABLE ddl_w SET (s3_endpoint = 'http://127.0.0.1:9000');
ALTER TABLE ddl_w SET (s3_endpoint = 'http://10.0.0.9:9000');
ALTER TABLE ddl_w RESET (warehouse);
ALTER TABLE ddl_w RESET (s3_endpoint);
SELECT * FROM ddl_w;

-- Teardown (dependents first; the regress database is shared).
DROP TABLE ddl_heap;
DROP VIEW ddl_view;
DROP SEQUENCE ddl_seq;
DROP TABLE ddl_mp;
DROP TABLE ddl_r;
DROP TABLE ddl_k;
DROP TABLE ddl_w;
DROP TABLE ddl_merge_c;
DROP TABLE ddl_merge_p;
DROP TABLE ddl_e;
DROP TABLE ddl_p;
DROP TABLE ddl_v;
DROP TABLE ddl_t;
DROP USER MAPPING FOR CURRENT_USER SERVER ddl_srv;
DROP SERVER ddl_srv;
DROP ROLE ddl_other;
DROP FUNCTION ddl_et_fn();
