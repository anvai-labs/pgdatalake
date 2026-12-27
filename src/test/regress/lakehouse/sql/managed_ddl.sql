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

-- The identity is fixed with the layout (extension 1.35, the reviews of
-- #199): SET or RESET of an identity key on an attached table would
-- re-point its rows at another remote table, whose files the next scan
-- would project by this table's column list; and SET or RESET of
-- write_mode with unpublished staged rows flips the scans to the catalog
-- base, where those rows do not exist. Pinning write_mode to the mode the
-- rows live under is allowed, auto_publish stays free, and a table without
-- an identity may still take one.
ALTER TABLE ddl_t SET (write_mode = 'cow');
ALTER TABLE ddl_t RESET (write_mode);
ALTER TABLE ddl_t SET (table = 'ns.other');
ALTER TABLE ddl_t RESET (s3_endpoint);
SELECT count(*) AS reset_of_unset_is_noop FROM ddl_t;
ALTER TABLE ddl_t SET (write_mode = 'staged');
-- a value that is not a String (a bare number) is no pin and never read
-- as one: with staged rows it is the same refusal -- never a crash
ALTER TABLE ddl_t SET (write_mode = 30);
-- a value omitted entirely is no pin either
ALTER TABLE ddl_t SET (write_mode);
-- the hint is a statement that runs, whatever the table is called
CREATE TABLE "ddl it's" (id int) USING lakehouse
    WITH (write_mode = 'staged', table = 'ns.q', endpoint = 'http://127.0.0.1:1', warehouse = 'w', s3_endpoint = 'http://127.0.0.1:1');
INSERT INTO "ddl it's" VALUES (1);
ALTER TABLE "ddl it's" RESET (write_mode);
DROP TABLE "ddl it's";
-- a namespaced option is core's, not an identity key of ours: not refused
-- (core stores it under its namespace; the option decoder ignores it)
ALTER TABLE ddl_t SET (toast.table = 'ns.other');
ALTER TABLE ddl_t SET (auto_publish = on);
SELECT lakehouse.table_auto_publish('ddl_t'::regclass) AS auto, count(*) AS n FROM ddl_t;
CREATE TABLE ddl_fresh (id int) USING lakehouse;
ALTER TABLE ddl_fresh SET (table = 'ns.ddl_fresh');
SELECT reloptions FROM pg_class WHERE relname = 'ddl_fresh';
-- the same bare number without staged rows is not the guard's: the
-- option's own validation answers (write_mode lazily at the first scan,
-- auto_publish at SET), as it did before the guard
ALTER TABLE ddl_fresh SET (write_mode = 30);
SELECT count(*) FROM ddl_fresh;
ALTER TABLE ddl_fresh SET (write_mode);
SELECT count(*) FROM ddl_fresh;
ALTER TABLE ddl_fresh SET (auto_publish = 30);
DROP TABLE ddl_fresh;

-- DDL that scans a managed table outside the executor (spec 22, extension
-- 1.35): VALIDATE CONSTRAINT and ATTACH PARTITION read the table through
-- ATRewriteTable's validation loop, in a context core resets per row. The
-- scan used to form each row's heap tuple in that context; the slot freed
-- it again at its next clear, and the double free corrupted the allocator
-- -- the next statement crashed. Rows are formed in the slot's context now:
-- both statements simply work.
ALTER TABLE ddl_mp1 ADD CONSTRAINT ddl_c CHECK (id > 0) NOT VALID;
ALTER TABLE ddl_mp1 VALIDATE CONSTRAINT ddl_c;
SELECT * FROM ddl_mp1 ORDER BY id;
CREATE TABLE ddl_mp2 (id int, g int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_mp2', 'ns.ddl_mp2', 'ddl_srv');
INSERT INTO ddl_mp2 VALUES (150, 30);
ALTER TABLE ddl_mp ATTACH PARTITION ddl_mp2 FOR VALUES FROM (100) TO (200);
INSERT INTO ddl_mp VALUES (160, 40);
SELECT * FROM ddl_mp ORDER BY id;
ALTER TABLE ddl_mp DETACH PARTITION ddl_mp2;
SELECT * FROM ddl_mp2 ORDER BY id;
-- a dropped managed table takes its legacy ledger rows with it: nothing
-- unreachable is left for the publisher's discovery, and a table created
-- under the same name never sees them (it has a new OID)
SELECT 'ddl_mp2'::regclass::oid AS mp2_oid \gset
DROP TABLE ddl_mp2;
SELECT count(*) = 0 AS no_ledger_rows FROM lakehouse.lakehouse_delta_segments
    WHERE relid = :'mp2_oid';

-- Core hands an AFTER ... FOR EACH ROW trigger its rows by looking up their
-- ctids after the statement, which a managed table cannot do.  Such a trigger,
-- and an enforced foreign key, is refused when it is created: on the table,
-- for a constraint, and through a partitioned parent.
CREATE TABLE ddl_tg (id int, g int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('ddl_tg', 'ns.ddl_tg', 'ddl_srv');
CREATE TABLE ddl_tg_seen (what text);
CREATE FUNCTION ddl_tg_rows() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ddl_tg_seen SELECT TG_OP || ' ' || count(*) || ' rows, ids ' || string_agg(id::text, ',') FROM added;
    RETURN NULL;
END $$;
CREATE FUNCTION ddl_tg_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ddl_tg_seen VALUES (TG_WHEN || ' ' || NEW.id);
    RETURN NEW;
END $$;
CREATE TRIGGER t AFTER INSERT ON ddl_tg FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
CREATE TRIGGER t AFTER DELETE ON ddl_tg REFERENCING OLD TABLE AS added FOR EACH ROW EXECUTE FUNCTION ddl_tg_rows();
CREATE CONSTRAINT TRIGGER t AFTER UPDATE ON ddl_tg DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
CREATE TABLE ddl_tg_key (id int PRIMARY KEY);
ALTER TABLE ddl_tg ADD FOREIGN KEY (id) REFERENCES ddl_tg_key;
ALTER TABLE ddl_tg ADD FOREIGN KEY (id) REFERENCES ddl_tg_key NOT VALID;
CREATE TABLE ddl_tg_fk (id int REFERENCES ddl_tg_key) USING lakehouse;
CREATE TABLE ddl_tg_top (id int, g int) PARTITION BY RANGE (id);
ALTER TABLE ddl_tg_top ATTACH PARTITION ddl_tg DEFAULT;
CREATE TRIGGER t AFTER INSERT ON ddl_tg_top FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
ALTER TABLE ddl_tg_top DETACH PARTITION ddl_tg;
CREATE TRIGGER t AFTER INSERT ON ddl_tg_top FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
ALTER TABLE ddl_tg_top ATTACH PARTITION ddl_tg DEFAULT;
CREATE TABLE ddl_tg_part PARTITION OF ddl_tg_top DEFAULT USING lakehouse;
DROP TABLE ddl_tg_top;
SELECT count(*) FROM pg_trigger WHERE tgrelid = 'ddl_tg'::regclass;
-- A key that is not enforced has no trigger.
ALTER TABLE ddl_tg ADD CONSTRAINT k FOREIGN KEY (id) REFERENCES ddl_tg_key NOT ENFORCED;
ALTER TABLE ddl_tg ALTER CONSTRAINT k ENFORCED;
ALTER TABLE ddl_tg DROP CONSTRAINT k;
-- The access method of a partitioned table is only a default: with a heap
-- partition alone it has its triggers and keys, until a managed one joins.
CREATE TABLE ddl_tg_heap (id int PRIMARY KEY, g int) PARTITION BY RANGE (id) USING lakehouse;
CREATE TABLE ddl_tg_heap1 PARTITION OF ddl_tg_heap FOR VALUES FROM (0) TO (100) USING heap;
CREATE TRIGGER t AFTER INSERT ON ddl_tg_heap FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
ALTER TABLE ddl_tg_heap ADD FOREIGN KEY (g) REFERENCES ddl_tg_key;
CREATE TABLE ddl_tg_refs (id int REFERENCES ddl_tg_heap);
INSERT INTO ddl_tg_heap VALUES (7);
INSERT INTO ddl_tg_refs VALUES (7);
INSERT INTO ddl_tg_refs VALUES (8);
DELETE FROM ddl_tg_seen RETURNING what;
DROP TABLE ddl_tg_refs;
ALTER TABLE ddl_tg_heap DROP CONSTRAINT ddl_tg_heap_pkey;
CREATE TABLE ddl_tg_heap2 PARTITION OF ddl_tg_heap DEFAULT;
DROP TABLE ddl_tg_heap;
-- A statement trigger gets the rows as a set, and a BEFORE ROW trigger of an
-- INSERT gets each at hand.
CREATE TRIGGER t AFTER INSERT ON ddl_tg REFERENCING NEW TABLE AS added
    FOR EACH STATEMENT EXECUTE FUNCTION ddl_tg_rows();
CREATE TRIGGER late AFTER INSERT ON ddl_tg FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
CREATE TRIGGER b BEFORE INSERT ON ddl_tg FOR EACH ROW EXECUTE FUNCTION ddl_tg_row();
INSERT INTO ddl_tg VALUES (1, 1), (2, 2);
SELECT * FROM ddl_tg_seen;
-- A table that has a refused trigger from before the rule (made here by
-- turning the statement trigger into one) refuses every write of its kind,
-- unless it is disabled or left out by the session's replication role.
DROP TRIGGER b ON ddl_tg;
BEGIN;
SET LOCAL allow_system_table_mods = on;
UPDATE pg_trigger SET tgtype = tgtype | 1, tgnewtable = NULL
    WHERE tgrelid = 'ddl_tg'::regclass AND tgname = 't';
ALTER TABLE ddl_tg DISABLE TRIGGER t;
ALTER TABLE ddl_tg ENABLE TRIGGER t;
COMMIT;
INSERT INTO ddl_tg VALUES (3, 3);
COPY ddl_tg FROM STDIN;
4	4
\.
SET session_replication_role = replica;
INSERT INTO ddl_tg VALUES (5, 5);
ALTER TABLE ddl_tg ENABLE REPLICA TRIGGER t;
INSERT INTO ddl_tg VALUES (0, 0);
RESET session_replication_role;
INSERT INTO ddl_tg VALUES (6, 6);
ALTER TABLE ddl_tg ENABLE ALWAYS TRIGGER t;
INSERT INTO ddl_tg VALUES (0, 0);
SET session_replication_role = replica;
INSERT INTO ddl_tg VALUES (0, 0);
RESET session_replication_role;
ALTER TABLE ddl_tg DISABLE TRIGGER t;
INSERT INTO ddl_tg VALUES (7, 7);
SELECT * FROM ddl_tg ORDER BY id;

-- A hook that was there before the library's is still called: this one refuses
-- what it sees.
CREATE ROLE regress_ddl_tg;
CREATE TABLE ddl_tg_other (id int);
ALTER TABLE ddl_tg_other OWNER TO regress_ddl_tg;
\c -
LOAD 'test_oat_hooks';
LOAD 'lakehouse';
SET test_oat_hooks.deny_object_access = on;
SET ROLE regress_ddl_tg;
CREATE TRIGGER t AFTER INSERT ON ddl_tg_other FOR EACH STATEMENT EXECUTE FUNCTION ddl_tg_row();
\c -
DROP TABLE ddl_tg_other;
DROP ROLE regress_ddl_tg;

-- Teardown (dependents first; the regress database is shared).
DROP TABLE ddl_tg;
DROP TABLE ddl_tg_key;
DROP TABLE ddl_tg_seen;
DROP FUNCTION ddl_tg_rows();
DROP FUNCTION ddl_tg_row();
DROP TABLE ddl_heap;
DROP VIEW ddl_view;
DROP SEQUENCE ddl_seq;
DROP TABLE ddl_mp;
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
