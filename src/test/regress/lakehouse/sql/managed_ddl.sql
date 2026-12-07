-- Managed tables and the DDL that changes their columns.
--
-- A ledger segment's rows are positional and keep the columns the table had
-- when they were written.  Before this test's slice every layout change lost
-- rows silently: a rebuild (ALTER COLUMN TYPE) copied nothing into the
-- replacement table and left every scan empty while count(*) still answered
-- from the ledger; ADD COLUMN hid the rows written before it; DROP COLUMN
-- hid the rows written while the column existed.
CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER ddl_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER ddl_srv OPTIONS (token 'owner-token');
CREATE TABLE ddl_t (id int, grp int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_t', 'ns.ddl_t', 'ddl_srv');
INSERT INTO ddl_t VALUES (1, 10), (2, 20);

-- A rebuild is refused before any row moves: ALTER TABLE would copy the
-- table into a new one and swap it in, and the swap discards the rows.
ALTER TABLE ddl_t ALTER COLUMN grp TYPE text;
SELECT * FROM ddl_t ORDER BY id;

-- ADD COLUMN is the change old rows survive: they read NULL for the new
-- column (the table format has no column defaults, so not the DEFAULT --
-- the same row reads NULL from the table's files once published), and rows
-- written afterwards carry their value.
ALTER TABLE ddl_t ADD COLUMN d int DEFAULT 7;
SELECT * FROM ddl_t ORDER BY id;
INSERT INTO ddl_t VALUES (3, 30, 3);
SELECT * FROM ddl_t ORDER BY id;
SELECT count(*) AS after_add FROM ddl_t;

-- Other ALTER TABLE actions are untouched.
ALTER TABLE ddl_t RENAME COLUMN grp TO g2;
ALTER TABLE ddl_t ALTER COLUMN id SET DEFAULT 0;
SELECT * FROM ddl_t ORDER BY id;

-- DROP COLUMN on rows that carry the column is refused ahead of the DDL
-- (the reader would have to fail every scan); the rows are intact.
ALTER TABLE ddl_t DROP COLUMN d;
ALTER TABLE ddl_t DROP COLUMN g2;
SELECT * FROM ddl_t ORDER BY id;

-- A role that does not own the table sees core's own refusal, as always.
CREATE ROLE ddl_other NOLOGIN;
SET ROLE ddl_other;
ALTER TABLE ddl_t DROP COLUMN d;
ALTER TABLE ddl_t ADD COLUMN e int;
RESET ROLE;

-- A column added after a write in the SAME transaction: the next write
-- under the changed layout is refused (55000) before it touches the pending
-- rows, which keep the columns they were written with -- the bound-capture
-- path's rule, now every staged table's.  Rolling the DDL back restores them.
BEGIN;
INSERT INTO ddl_t VALUES (4, 40, 4);
SAVEPOINT s;
ALTER TABLE ddl_t ADD COLUMN e int;
INSERT INTO ddl_t VALUES (5, 50, 5, 5);
ROLLBACK TO s;
INSERT INTO ddl_t VALUES (6, 60, 6);
COMMIT;
SELECT * FROM ddl_t ORDER BY id;

-- Without a later write the transaction commits: its rows were staged under
-- the columns they were written with and read NULL for the added column.
BEGIN;
INSERT INTO ddl_t VALUES (7, 70, 7);
ALTER TABLE ddl_t ADD COLUMN e int;
COMMIT;
SELECT * FROM ddl_t ORDER BY id;

-- A segment that does not decode under the table's columns fails the scan
-- (it is never skipped), with the reason; count(*) still answers from the
-- ledger's row_count.
INSERT INTO lakehouse.lakehouse_delta_segments (seg_id, relid, payload, row_count)
    OVERRIDING SYSTEM VALUE VALUES (240001, 'ddl_t'::regclass, convert_to('[[9,90,9,9,9]]', 'UTF8'), 1);
SELECT * FROM ddl_t ORDER BY id;
SELECT count(*) AS with_bad_segment FROM ddl_t;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE seg_id = 240001;
SELECT count(*) AS after_bad_segment FROM ddl_t;

-- A table without staged rows may drop a column; a rebuild is refused
-- whatever the table holds (CLUSTER's rule).
CREATE TABLE ddl_e (id int, x int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_e', 'ns.ddl_e', 'ddl_srv');
ALTER TABLE ddl_e ALTER COLUMN id TYPE bigint;
ALTER TABLE ddl_e DROP COLUMN x;
SELECT count(*) AS empty_dropped FROM ddl_e;

-- A heap table in the same database keeps its ordinary ALTER TABLE.
CREATE TABLE ddl_heap (a int, b int);
INSERT INTO ddl_heap VALUES (1, 2);
ALTER TABLE ddl_heap DROP COLUMN b;
ALTER TABLE ddl_heap ALTER COLUMN a TYPE bigint;
SELECT * FROM ddl_heap;

-- Teardown (dependents first; the regress database is shared).
DROP TABLE ddl_heap;
DROP TABLE ddl_e;
DROP TABLE ddl_t;
DROP USER MAPPING FOR CURRENT_USER SERVER ddl_srv;
DROP SERVER ddl_srv;
DROP ROLE ddl_other;
