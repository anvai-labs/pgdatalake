-- The table identity travels with the table (module 03): attach_table keeps
-- the attach row's facts by NAME in a configuration table pg_dump carries, a
-- restore's tables get their attach rows back from it with one call, and the
-- by-name record follows a RENAME, a SET SCHEMA, a renamed schema and a
-- drop.  The live restore is the CI fixture's (managed-dump-restore-check.py);
-- here the restore's effect is made by hand: the attach rows deleted, the
-- by-name record left as a dump would restore it.
CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER reattach_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER reattach_srv OPTIONS (token 'owner-token');
CREATE SERVER reattach_srv2 FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh2');

-- attach_table records both: the attach row by OID, the record by name.
CREATE TABLE reattach_t (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('reattach_t', 'ns.reattach_t', 'reattach_srv');
CREATE TABLE reattach_u (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('reattach_u', 'ns2.reattach_u', 'reattach_srv2');
SELECT schema_name, table_name, identity, server_name
  FROM lakehouse.managed_table_attachments
 WHERE table_name LIKE 'reattach%' ORDER BY schema_name, table_name;
SELECT 'lakehouse.managed_table_attachments'::regclass = ANY(extconfig) AS carried_by_dump
  FROM pg_extension WHERE extname = 'lakehouse';

-- The ledger's identity, and a segment the ledger has produced (a restored
-- database whose rows were loaded before the call: the rotation's other
-- branch, since a ledger that holds segments is never rotated here).
CREATE TEMP TABLE reattach_probe (name text, value bigint);
INSERT INTO reattach_probe VALUES ('before', lakehouse.ledger_identity());
SET lakehouse.write_mode = 'staged';
INSERT INTO reattach_t VALUES (1);
INSERT INTO reattach_probe VALUES ('segments', lakehouse.ledger_max_segment());

-- The restore's effect, by hand: this table's attach row deleted, its
-- by-name record left as a dump would restore it.
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_u'::regclass;
SELECT count(*) FROM reattach_u;

-- One call: the record is attached with its own server, and the ledger's
-- identity kept (it holds segments).  The tables of other tests are
-- attached already and skipped silently.
SELECT lakehouse.reattach_dumped_tables();
INSERT INTO reattach_probe VALUES ('after', lakehouse.ledger_identity());
SELECT m.identity, s.srvname FROM lakehouse.managed_tables m
  JOIN pg_foreign_server s ON s.oid = m.serverid
 WHERE m.relid = 'reattach_u'::regclass;
SELECT a.value = b.value AS identity_kept, c.value > 0 AS segments_before
  FROM reattach_probe a, reattach_probe b, reattach_probe c
 WHERE a.name = 'after' AND b.name = 'before' AND c.name = 'segments';
RESET lakehouse.write_mode;

-- Already attached: nothing to do.
SELECT lakehouse.reattach_dumped_tables();
INSERT INTO reattach_probe VALUES ('again', lakehouse.ledger_identity());
SELECT a.value = b.value AS identity_kept_again
  FROM reattach_probe a, reattach_probe b
 WHERE a.name = 'again' AND b.name = 'after';

-- The record follows a RENAME.
ALTER TABLE reattach_t RENAME TO reattach_v;
SELECT schema_name, table_name FROM lakehouse.managed_table_attachments
 WHERE table_name LIKE 'reattach%' ORDER BY table_name;
SELECT string_agg(id::text, ',') FROM reattach_v;
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_v'::regclass;
SELECT lakehouse.reattach_dumped_tables(NULL);
SELECT count(*) AS reattached_after_rename FROM lakehouse.managed_tables
 WHERE relid = 'reattach_v'::regclass AND identity = 'ns.reattach_t';

-- The record follows a SET SCHEMA.
CREATE SCHEMA reattach_s2;
ALTER TABLE reattach_v SET SCHEMA reattach_s2;
SELECT schema_name, table_name FROM lakehouse.managed_table_attachments
 WHERE table_name = 'reattach_v';

-- A SET SCHEMA to the table's own schema is core's no-op: the record stays.
ALTER TABLE reattach_s2.reattach_v SET SCHEMA reattach_s2;
SELECT schema_name, table_name FROM lakehouse.managed_table_attachments
 WHERE table_name = 'reattach_v';

-- A renamed schema moves every record in it.
ALTER SCHEMA reattach_s2 RENAME TO reattach_s3;
SELECT schema_name, table_name FROM lakehouse.managed_table_attachments
 WHERE table_name = 'reattach_v';

-- A record whose table is not in this database (dropped elsewhere, or the
-- dump restored without it): skipped with a WARNING, nothing re-attached,
-- no rotation.
INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 'reattach_gone', 'ns.gone', 'reattach_srv');
SELECT lakehouse.reattach_dumped_tables();
INSERT INTO reattach_probe VALUES ('gone', lakehouse.ledger_identity());
SELECT a.value = b.value AS identity_kept_after_skip
  FROM reattach_probe a, reattach_probe b
 WHERE a.name = 'gone' AND b.name = 'after';
DELETE FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_gone';

-- A record for a table that is not a managed table: skipped.
CREATE TABLE reattach_heap (id int);
INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 'reattach_heap', 'ns.heap', 'reattach_srv');
SELECT lakehouse.reattach_dumped_tables();
SELECT count(*) AS heap_not_attached FROM lakehouse.managed_tables
 WHERE relid = 'reattach_heap'::regclass;
DELETE FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_heap';

-- Not the table's owner: skipped, the attach row stays away.  A role that
-- is not the owner calls the function for the owner's table.
CREATE ROLE reattach_owner;
CREATE TABLE reattach_owned (id int) USING lakehouse WITH (write_mode = 'staged');
ALTER TABLE reattach_owned OWNER TO reattach_owner;
INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 'reattach_owned', 'ns.owned', 'reattach_srv');
CREATE ROLE reattach_stranger;
GRANT USAGE ON SCHEMA lakehouse TO reattach_stranger;
SET ROLE reattach_stranger;
SELECT lakehouse.reattach_dumped_tables();
RESET ROLE;
SELECT count(*) AS attach_rows_for_owned FROM lakehouse.managed_tables
 WHERE relid = 'reattach_owned'::regclass;

-- A record that names no server, with no argument: skipped.
INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 'reattach_u2', 'ns.u2', NULL);
CREATE TABLE reattach_u2 (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.reattach_dumped_tables();
SELECT count(*) AS attach_rows_for_noserver FROM lakehouse.managed_tables
 WHERE relid = 'reattach_u2'::regclass;

-- A record whose server does not exist: the restore is incomplete, and the
-- call refuses as a whole (nothing it did stands).
INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 'reattach_nosrv', 'ns.nosrv', 'reattach_missing');
CREATE TABLE reattach_nosrv (id int) USING lakehouse WITH (write_mode = 'staged');
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_u'::regclass;
SELECT lakehouse.reattach_dumped_tables();
SELECT count(*) AS attach_rows_after_refusal FROM lakehouse.managed_tables
 WHERE relid IN ('reattach_nosrv'::regclass, 'reattach_u'::regclass);

-- A server argument overrides every record's server.
DELETE FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_nosrv';
SELECT lakehouse.reattach_dumped_tables('reattach_srv');
SELECT s.srvname FROM lakehouse.managed_tables m JOIN pg_foreign_server s ON s.oid = m.serverid
 WHERE m.relid IN ('reattach_u'::regclass, 'reattach_u2'::regclass) ORDER BY 1;

-- A dropped table loses its record with its attach row (their OIDs kept,
-- since the names stop resolving).
INSERT INTO reattach_probe
 SELECT 'oid ' || relid, relid::bigint FROM lakehouse.managed_tables
 WHERE relid IN ('reattach_owned'::regclass, 'reattach_nosrv'::regclass, 'reattach_u2'::regclass, 'reattach_u'::regclass);
DROP TABLE reattach_owned, reattach_nosrv, reattach_u2, reattach_u CASCADE;
SELECT count(*) AS records_left_for_dropped FROM lakehouse.managed_table_attachments
 WHERE table_name IN ('reattach_owned', 'reattach_nosrv', 'reattach_u2', 'reattach_u');
SELECT count(*) AS attach_rows_left_for_dropped FROM lakehouse.managed_tables
 WHERE relid IN (SELECT value::oid FROM reattach_probe WHERE name LIKE 'oid %');

-- The record's names are the catalog's: a table off the search path with
-- a name that needs quoting is recorded under its own two names -- a
-- regclass would have rendered it schema-qualified and quoted -- and
-- re-attached by them.
CREATE SCHEMA reattach_s9;
CREATE TABLE reattach_s9."Odd Name" (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('reattach_s9."Odd Name"'::regclass, 'ns.odd', 'reattach_srv');
SELECT schema_name, table_name, identity FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.odd';
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_s9."Odd Name"'::regclass;
SELECT lakehouse.reattach_dumped_tables();
SELECT m.identity FROM lakehouse.managed_tables m
 WHERE m.relid = 'reattach_s9."Odd Name"'::regclass;
DROP TABLE reattach_s9."Odd Name" CASCADE;
DROP SCHEMA reattach_s9;
SELECT count(*) AS odd_record_gone FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.odd';

-- A partitioned managed table carries a record too: it follows a rename
-- and it is re-attached.
CREATE TABLE reattach_pp (id int) PARTITION BY RANGE (id) USING lakehouse;
SELECT lakehouse.attach_table('reattach_pp'::regclass, 'ns.pp', 'reattach_srv');
ALTER TABLE reattach_pp RENAME TO reattach_pq;
SELECT table_name, identity FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.pp';
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_pq'::regclass;
SELECT lakehouse.reattach_dumped_tables();
SELECT count(*) AS pp_reattached FROM lakehouse.managed_tables
 WHERE relid = 'reattach_pq'::regclass;
DROP TABLE reattach_pq CASCADE;
SELECT count(*) AS pp_record_gone FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.pp';

-- A stale record under the name a renamed schema takes (a partial restore
-- left it) must not refuse the bookkeeping, as for a renamed table: the
-- record that moves wins.
INSERT INTO lakehouse.managed_table_attachments
    VALUES ('reattach_s8', 'reattach_w', 'ns.stale', 'reattach_srv');
CREATE SCHEMA reattach_s7;
CREATE TABLE reattach_s7.reattach_w (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('reattach_s7.reattach_w', 'ns.w', 'reattach_srv');
ALTER SCHEMA reattach_s7 RENAME TO reattach_s8;
SELECT schema_name, table_name, identity FROM lakehouse.managed_table_attachments
 WHERE table_name = 'reattach_w';
DROP TABLE reattach_s8.reattach_w CASCADE;
DROP SCHEMA reattach_s8;
SELECT count(*) AS w_records_gone FROM lakehouse.managed_table_attachments
 WHERE table_name = 'reattach_w';

-- One refusal, four lines at most: SQLSTATE, message, DETAIL, HINT (when
-- there is one); "no error" when the statement went through.
CREATE FUNCTION pg_temp.refusal(statement text) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
    s text; m text; d text; h text;
BEGIN
    EXECUTE statement;
    RETURN NEXT 'no error';
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS s = RETURNED_SQLSTATE, m = MESSAGE_TEXT,
                            d = PG_EXCEPTION_DETAIL, h = PG_EXCEPTION_HINT;
    RETURN NEXT 'state ' || s;
    RETURN NEXT 'message ' || m;
    IF coalesce(d, '') <> '' THEN RETURN NEXT 'detail ' || d; END IF;
    IF coalesce(h, '') <> '' THEN RETURN NEXT 'hint ' || h; END IF;
END $$;

-- A temporary table takes no identity: it ends with its session, while the
-- attach row and the rows staged for it would stay in the catalog, naming a
-- relation that no longer exists.
CREATE TEMP TABLE reattach_tmp (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('reattach_tmp', 'ns.tmp', 'reattach_srv')$$);
SELECT count(*) AS tmp_attached FROM lakehouse.managed_tables
 WHERE relid = 'reattach_tmp'::regclass;
SELECT count(*) AS tmp_records FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.tmp';

-- The test is the relation's own persistence, not its namespace: the toast
-- relation of a temporary table (a heap one: a managed table has none) is
-- temporary alike, and is refused alike.
CREATE TEMP TABLE reattach_tmp2 (id int, val text);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table(
    (SELECT reltoastrelid::regclass FROM pg_catalog.pg_class
      WHERE oid = 'reattach_tmp2'::regclass), 'ns.toast', 'reattach_srv')$$);
SELECT count(*) AS toast_records FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.toast';
DROP TABLE reattach_tmp2;

-- The writer refuses it too: an identity named in WITH options is read
-- there, and the rows staged through it would outlive the table.
CREATE TEMP TABLE reattach_tmp3 (id int) USING lakehouse WITH (table = 'ns.opt',
    write_mode = 'staged', endpoint = 'http://127.0.0.1:9', warehouse = 'wh',
    s3_endpoint = 'http://127.0.0.1:9');
SELECT pg_temp.refusal($$INSERT INTO reattach_tmp3 VALUES (1)$$);
SELECT count(*) AS tmp_segments FROM lakehouse.lakehouse_delta_segments
 WHERE relid = 'reattach_tmp3'::regclass;
DROP TABLE reattach_tmp3;

-- No path gives a temporary table an identity: a record naming one (a
-- session's temporary table by its namespace -- a record written before
-- 1.41 refused them) is skipped by reattach_dumped_tables, which attaches
-- nothing (the WARNING is kept from the output: the namespace's number
-- is the session's).
INSERT INTO lakehouse.managed_table_attachments
    VALUES ((SELECT pg_my_temp_schema()::regnamespace::text), 'reattach_tmp', 'ns.tmp', 'reattach_srv');
SET client_min_messages = ERROR;
SELECT lakehouse.reattach_dumped_tables();
RESET client_min_messages;
SELECT count(*) AS tmp_attached_by_record FROM lakehouse.managed_tables
 WHERE relid = 'reattach_tmp'::regclass;
DELETE FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_tmp';
DROP TABLE reattach_tmp;

-- A relation that is not a table takes none, permanent or not: a view, and
-- a permanent table's index and toast relation.
CREATE VIEW reattach_v AS SELECT 1 AS id;
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('reattach_v', 'ns.view', 'reattach_srv')$$);
DROP VIEW reattach_v;
CREATE TABLE reattach_heap2 (id int, val text);
CREATE INDEX reattach_heap2_idx ON reattach_heap2 (id);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('reattach_heap2_idx', 'ns.index', 'reattach_srv')$$);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table(
    (SELECT reltoastrelid::regclass FROM pg_catalog.pg_class
      WHERE oid = 'reattach_heap2'::regclass), 'ns.toast2', 'reattach_srv')$$);
SELECT count(*) AS non_table_records FROM lakehouse.managed_table_attachments
 WHERE identity IN ('ns.view', 'ns.index', 'ns.toast2');
DROP TABLE reattach_heap2;

-- A regclass naming a relation that is no longer there is refused by its
-- OID, with nothing written; so is no regclass at all.
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('99999999'::regclass, 'ns.gone', 'reattach_srv')$$);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table(NULL::regclass, 'ns.null', 'reattach_srv')$$);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('reattach_s3.reattach_v', NULL, 'reattach_srv')$$);
SELECT pg_temp.refusal($$SELECT lakehouse.attach_table('reattach_s3.reattach_v', 'ns.null', NULL)$$);
SELECT count(*) AS rows_without_identity FROM lakehouse.managed_tables
 WHERE identity IS NULL OR serverid IS NULL;
SELECT count(*) AS rows_for_gone FROM lakehouse.managed_tables
 WHERE identity IN ('ns.gone', 'ns.null');

-- A dropped schema takes the records that name it, with its tables or
-- without: a record is a table's, and no table of that schema is left. A
-- same-named record in another schema stays.
CREATE SCHEMA reattach_s11;
INSERT INTO lakehouse.managed_table_attachments
    VALUES ('reattach_s11', 'no_such_table', 'ns.stale2', 'reattach_srv');
DROP SCHEMA reattach_s11;
SELECT count(*) AS empty_schema_records_gone FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.stale2';

CREATE SCHEMA reattach_s12;
CREATE TABLE reattach_s12.reattach_z (id int) USING lakehouse WITH (write_mode = 'staged');
INSERT INTO lakehouse.managed_table_attachments
    VALUES ('reattach_s12', 'reattach_v', 'ns.lookalike', 'reattach_srv');
SELECT lakehouse.attach_table('reattach_s12.reattach_z', 'ns.z', 'reattach_srv');
INSERT INTO reattach_probe
 SELECT 'oid z', relid::bigint FROM lakehouse.managed_tables
  WHERE relid = 'reattach_s12.reattach_z'::regclass;
DROP SCHEMA reattach_s12 CASCADE;
SELECT count(*) AS cascade_records_gone FROM lakehouse.managed_table_attachments
 WHERE schema_name = 'reattach_s12';
SELECT count(*) AS cascade_attach_rows_gone FROM lakehouse.managed_tables
 WHERE relid = (SELECT value::oid FROM reattach_probe WHERE name = 'oid z');
SELECT count(*) AS lookalike_kept FROM lakehouse.managed_table_attachments
 WHERE schema_name = 'reattach_s3' AND table_name = 'reattach_v';

-- The record keeps the server's catalog name: the lookup takes a name, so
-- an argument longer than one is cut to it there, and the record holds what
-- was found.
CREATE SERVER lllllllllllllllllllllllllllllllllllllllllllllllllllllllllllllll FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE TABLE reattach_l (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('reattach_l', 'ns.long', repeat('l', 70));
SELECT server_name = repeat('l', 63) AS catalog_name_kept, length(server_name) FROM lakehouse.managed_table_attachments
 WHERE identity = 'ns.long';
-- The function reads the catalog under its own search_path: a table named
-- like the catalog's, ahead of pg_catalog in the caller's, hides nothing.
CREATE TABLE pg_foreign_server (LIKE pg_catalog.pg_foreign_server);
SET search_path = public, pg_catalog;
SELECT lakehouse.attach_table('reattach_l', 'ns.shadow', repeat('l', 70));
RESET search_path;
SELECT count(*) AS attached_under_a_shadow FROM lakehouse.managed_tables
 WHERE relid = 'reattach_l'::regclass AND identity = 'ns.shadow';
DROP TABLE public.pg_foreign_server;
DROP TABLE reattach_l CASCADE;
DROP SERVER lllllllllllllllllllllllllllllllllllllllllllllllllllllllllllllll;

-- The settings in a table's row (set_table_option) are in its record too,
-- and come back with the identity.
CREATE VIEW reattach_settings AS
SELECT c.relname, lakehouse.table_row_settings(m) AS in_row, a.settings AS in_record
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN lakehouse.managed_tables m ON m.relid = c.oid
  LEFT JOIN lakehouse.managed_table_attachments a ON a.schema_name = n.nspname AND a.table_name = c.relname
 WHERE c.relname LIKE 'reattach\_set%' AND c.relkind = 'r';
CREATE TABLE reattach_set (id int) USING lakehouse;
SELECT lakehouse.attach_table('reattach_set', 'ns.set', 'reattach_srv');
TABLE reattach_settings;
SELECT lakehouse.set_table_option('reattach_set', name, value)
  FROM (VALUES ('auto_publish', 'off'), ('publish_max_delay', '3h'), ('publish_target_bytes', 'off'),
               ('target_file_size', '64MB'), ('parquet_compression', 'snappy'),
               ('parquet_row_group_size', '16MB'), ('parquet_row_group_rows', '50000'),
               ('parquet_bloom_columns', 'id'), ('parquet_bloom_fpp', '0.02'),
               ('write_mode', 'staged')) AS v(name, value);
SELECT in_row = in_record AS same, jsonb_pretty(in_record) FROM reattach_settings;
-- Every column of the row is one of its facts or a setting in the list: a new
-- setting that the list lacks shows here.
SELECT attname FROM pg_attribute
 WHERE attrelid = 'lakehouse.managed_tables'::regclass AND attnum > 0 AND NOT attisdropped
   AND attname NOT IN ('relid', 'identity', 'serverid', 'snapshot_id', 'base_snapshot_id')
EXCEPT SELECT jsonb_object_keys(in_record) FROM reattach_settings;
-- An update that changes no setting, as a publish makes one, leaves the
-- record's row version alone; a reset and a change past the function reach it.
SELECT xmin AS before, ctid AS at FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_set' \gset
UPDATE lakehouse.managed_tables SET base_snapshot_id = 7 WHERE relid = 'reattach_set'::regclass;
SELECT xmin = :'before'::xid AND ctid = :'at'::tid AS untouched
  FROM lakehouse.managed_table_attachments WHERE table_name = 'reattach_set';
SELECT lakehouse.set_table_option('reattach_set', 'publish_max_delay', NULL);
UPDATE lakehouse.managed_tables SET parquet_compression = 'zstd' WHERE relid = 'reattach_set'::regclass;
SELECT in_row = in_record AS same, in_record ? 'publish_max_delay' AS delay, in_record->>'parquet_compression' AS codec
  FROM reattach_settings;
-- The record keeps them through a rename. The restore's effect by hand, then
-- one call, by an owner who may write neither table.
ALTER TABLE reattach_set RENAME TO reattach_set2;
ALTER TABLE reattach_set2 OWNER TO reattach_owner;
SELECT in_record AS dumped FROM reattach_settings \gset
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
GRANT USAGE ON SCHEMA lakehouse TO reattach_owner;
SET ROLE reattach_owner;
SELECT lakehouse.reattach_dumped_tables();
RESET ROLE;
SELECT in_row = :'dumped' AS row_back, in_record = :'dumped' AS record_kept FROM reattach_settings;
-- An owner who may write the rows and not the records sets a setting, and the
-- record follows.
GRANT SELECT, UPDATE ON lakehouse.managed_tables TO reattach_owner;
SET ROLE reattach_owner;
SELECT lakehouse.set_table_option('reattach_set2', 'parquet_row_group_rows', '60000');
SELECT count(*) FROM lakehouse.managed_table_attachments;
RESET ROLE;
REVOKE SELECT, UPDATE ON lakehouse.managed_tables FROM reattach_owner;
REVOKE USAGE ON SCHEMA lakehouse FROM reattach_owner;
SELECT in_row = in_record AS same, in_record->>'parquet_row_group_rows' AS row_group_rows FROM reattach_settings;
SELECT in_record AS dumped FROM reattach_settings \gset
-- An attach by hand does the same for the same identity.
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv2');
SELECT in_row = :'dumped' AS row_back, in_record = :'dumped' AS record_kept FROM reattach_settings;
-- Attached again to another table while its row holds them, it keeps them.
SELECT lakehouse.attach_table('reattach_set2', 'ns.set_other', 'reattach_srv');
SELECT in_row = :'dumped' AS row_kept, in_record = :'dumped' AS record_kept FROM reattach_settings;
-- A record of another identity gives nothing, and does not stay.
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv');
TABLE reattach_settings;
-- A setting that is refused, and one that this version does not know, fail
-- the call by either route, with nothing attached; the hint's statement is
-- the way on.  (The errors' context has an OID.)
\set SHOW_CONTEXT never
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
UPDATE lakehouse.managed_table_attachments
   SET settings = '{"write_mode": "staged", "a_later_setting": "on"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv');
UPDATE lakehouse.managed_table_attachments
   SET settings = '{"write_mode": "staged", "parquet_bloom_columns": "gone"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
UPDATE lakehouse.managed_table_attachments
   SET settings = '{"write_mode": "staged", "target_file_size": "big"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
\echo :LAST_ERROR_SQLSTATE
BEGIN;
UPDATE lakehouse.managed_table_attachments SET settings = '{"publish_max_delay": "soon"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
ROLLBACK;
BEGIN;
UPDATE lakehouse.managed_table_attachments SET settings = '{"publish_target_bytes": "huge"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
ROLLBACK;
-- Each setting with a value it does not take is named, with the way on; the
-- column of the Bloom filter list has a type that no filter takes.
CREATE FUNCTION pg_temp.refused(name text, value text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE hint text;
BEGIN
    UPDATE lakehouse.managed_table_attachments SET settings = jsonb_build_object(name, value)
     WHERE table_name = 'reattach_set2';
    PERFORM lakehouse.reattach_dumped_tables();
    RETURN 'taken';
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS hint = PG_EXCEPTION_HINT;
    RETURN SQLSTATE || ' ' || split_part(SQLERRM, ': ', 1) || ' | ' || (hint LIKE '%settings - ' || quote_literal(name) || ' WHERE%');
END $$;
ALTER TABLE reattach_set2 ALTER COLUMN id TYPE oid;
SELECT pg_temp.refused(attname, CASE attname WHEN 'parquet_bloom_columns' THEN 'id' ELSE 'bogus' END)
  FROM pg_attribute
 WHERE attrelid = 'lakehouse.managed_tables'::regclass AND attnum > 0 AND NOT attisdropped
   AND attname NOT IN ('relid', 'identity', 'serverid', 'snapshot_id', 'base_snapshot_id')
 ORDER BY attname;
TABLE reattach_settings;
UPDATE lakehouse.managed_table_attachments SET settings = settings - 'target_file_size' WHERE schema_name = 'public' AND table_name = 'reattach_set2';
SELECT lakehouse.reattach_dumped_tables();
TABLE reattach_settings;
-- Staged by its row and cow by its option, a table is cow: no warning.
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
ALTER TABLE reattach_set2 SET (write_mode = 'cow');
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv');
-- An error that is not the setting's keeps its own words: no advice to give
-- the setting up.
DELETE FROM lakehouse.managed_tables WHERE relid = 'reattach_set2'::regclass;
GRANT USAGE ON SCHEMA lakehouse TO reattach_stranger;
GRANT SELECT, INSERT, UPDATE ON lakehouse.managed_tables, lakehouse.managed_table_attachments TO reattach_stranger;
SET ROLE reattach_stranger;
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv');
UPDATE lakehouse.managed_table_attachments SET settings = '{"publish_max_delay": "3h"}' WHERE table_name = 'reattach_set2';
SELECT lakehouse.attach_table('reattach_set2', 'ns.set', 'reattach_srv');
RESET ROLE;
REVOKE SELECT, INSERT, UPDATE ON lakehouse.managed_tables, lakehouse.managed_table_attachments FROM reattach_stranger;
\set SHOW_CONTEXT errors
DROP VIEW reattach_settings;
DROP TABLE reattach_set2 CASCADE;

DROP TABLE reattach_s3.reattach_v, reattach_heap CASCADE;
DROP SCHEMA reattach_s3;
DROP USER MAPPING FOR CURRENT_USER SERVER reattach_srv;
DROP SERVER reattach_srv, reattach_srv2 CASCADE;
REVOKE USAGE ON SCHEMA lakehouse FROM reattach_stranger;
DROP ROLE reattach_owner, reattach_stranger;
