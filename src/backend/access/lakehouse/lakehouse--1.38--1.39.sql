\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.39'" to load this file. \quit

-- Module 03, "the table identity travels with the table" (2026-12-10): a
-- managed table's identity is a row of managed_tables keyed by the table's
-- OID, which a logical dump does not carry, so a restore refused the table's
-- rows and the identity was re-made by hand. This table keeps the same facts
-- keyed by NAME, in a configuration table pg_dump carries, and
-- lakehouse.reattach_dumped_tables() rebuilds the attach rows from it after a
-- restore. Names are kept current by attach_table, the drop collector and the
-- DDL hook (RENAME, SET SCHEMA, a renamed schema). A temporary table takes no
-- record: its namespace is gone with the session, while a record would travel
-- in every dump of the database and name a table no restore brings back.
-- Heap whatever the session's default access method: an upgrade can run
-- where default_table_access_method = lakehouse, and a managed table
-- refuses this primary key (managed-v3-delete-guard-check pins it).
CREATE TABLE lakehouse.managed_table_attachments (
    schema_name  text NOT NULL,
    table_name   text NOT NULL,
    identity     text NOT NULL,
    server_name  text,
    PRIMARY KEY (schema_name, table_name)
) USING heap;

-- Every table attached before this version.
INSERT INTO lakehouse.managed_table_attachments
    (schema_name, table_name, identity, server_name)
SELECT n.nspname, c.relname, m.identity, s.srvname
  FROM lakehouse.managed_tables m
  JOIN pg_catalog.pg_class c ON c.oid = m.relid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_foreign_server s ON s.oid = m.serverid
 WHERE c.relpersistence <> 't'
ON CONFLICT DO NOTHING;

SELECT pg_catalog.pg_extension_config_dump('lakehouse.managed_table_attachments', '');

COMMENT ON TABLE lakehouse.managed_table_attachments IS
    'the managed tables'' identities by name (module 03): what pg_dump carries of an attach row, for lakehouse.reattach_dumped_tables() after a restore';
REVOKE ALL ON lakehouse.managed_table_attachments FROM PUBLIC;

CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    srv oid;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid INTO srv FROM pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03). The names are
    -- the catalog's: a regclass renders a table off the search path
    -- schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    -- A temporary table leaves no record (a temporary table is in the
    -- session's own namespace, and no table of it comes back with a dump).
    SELECT n.nspname, c.relname, n.oid = pg_catalog.pg_my_temp_schema()
      INTO schema, name, is_temp
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    IF NOT is_temp THEN
        INSERT INTO lakehouse.managed_table_attachments
            (schema_name, table_name, identity, server_name)
        VALUES (schema, name, identity, server::text)
        ON CONFLICT (schema_name, table_name) DO UPDATE
        SET identity = EXCLUDED.identity,
            server_name = EXCLUDED.server_name;
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name (managed_table_attachments, which pg_dump carries)';

-- The drop collector takes the by-name record with the attach row.
CREATE OR REPLACE FUNCTION lakehouse.managed_tables_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lakehouse.managed_v3_tombstones
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.lakehouse_delta_segments
    WHERE authority_id IS NULL AND relid IN (
        SELECT objid::oid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_capture_state
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_tables
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_table_attachments
    WHERE (schema_name, table_name) IN (
        SELECT schema_name, object_name FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
END $$;
COMMENT ON FUNCTION lakehouse.managed_tables_drop_gc() IS
    'sql_drop event trigger: a dropped managed table loses its attach row, its by-name record, its capture state, its v3 tombstones and its legacy ledger rows (spec 22, #199 reviews; module 03)';

CREATE FUNCTION lakehouse.reattach_dumped_tables(server text DEFAULT NULL)
RETURNS integer
AS 'MODULE_PATHNAME', 'pg_lakehouse_reattach_dumped_tables'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.reattach_dumped_tables(text) IS
    'after a logical restore (module 03): rebuild every managed table''s attach row from the by-name record pg_dump carried, for the tables the caller owns; returns how many. Rotates the ledger identity when the ledger has produced no segment (a restored database publishes as a new ledger). A NULL server keeps each record''s server; a name overrides it';
