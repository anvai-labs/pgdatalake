\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.40'" to load this file. \quit

-- Follow-ups of the #247 reviews (module 03, "the table identity travels
-- with the table").
--
-- A dropped schema takes the records that name it, as a dropped table takes
-- its own. A record is a table's, and no table of a dropped schema is left: a
-- stale one under that name would warn at every reattach_dumped_tables().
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
        WHERE object_type = 'table')
       OR schema_name IN (
        SELECT object_name FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'schema');
END $$;
COMMENT ON FUNCTION lakehouse.managed_tables_drop_gc() IS
    'sql_drop event trigger: a dropped managed table loses its attach row, its by-name record, its capture state, its v3 tombstones and its legacy ledger rows, and a dropped schema the records that name it (spec 22, #199 reviews; module 03)';

-- The record keeps the server's catalog name. The lookup takes a name, so an
-- argument longer than one was cut to it there; the record holds what the
-- lookup found, and reattach_dumped_tables() finds the same server again.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_foreign_server s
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
        VALUES (schema, name, identity, srvname)
        ON CONFLICT (schema_name, table_name) DO UPDATE
        SET identity = EXCLUDED.identity,
            server_name = EXCLUDED.server_name;
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries)';
