\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.41'" to load this file. \quit

-- Extension-script hygiene, from the reviews of #247 and #257.
--
-- attach_table refuses a temporary table. An identity is a row keyed by the
-- table's OID and the rows staged for it, and none of that ends with the
-- session that created a temporary table: after it, the attach row and the
-- staged rows stayed in the catalog, naming a relation that no longer
-- exists. The test is the relation's own persistence, the codebase's
-- (relpersistence), not its namespace: another session's temporary table
-- named by its pg_temp_N schema, and a temporary table's toast relation,
-- are temporary alike. This function gives a temporary table no identity;
-- an identity named in WITH options is read by the writer, not here.
--
-- The function reads the catalog under a fixed search_path: it named
-- pg_foreign_server unqualified, under the caller's.
--
-- The older scripts' tables are declared heap in this version of the tree
-- (not by this file: a script runs once per database), so an install or an
-- upgrade names their access method whatever the session's default.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_catalog.pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    -- The names are the catalog's: a regclass renders a table off the search
    -- path schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    SELECT n.nspname, c.relname, c.relpersistence = 't'
      INTO schema, name, is_temp
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    -- the caller's regclass may name a relation dropped since: refused by
    -- its OID, with nothing written
    IF NOT FOUND THEN
        RAISE EXCEPTION 'relation with OID % does not exist', target
            USING ERRCODE = '42P01';
    END IF;
    IF is_temp THEN
        RAISE EXCEPTION 'a temporary table cannot take a lakehouse identity'
            USING ERRCODE = '0A000',
                  DETAIL = 'An identity is a row keyed by the table''s OID and the rows staged for it, and a temporary table ends with its session.',
                  HINT = 'Create the table as a regular table.';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03)
    INSERT INTO lakehouse.managed_table_attachments
        (schema_name, table_name, identity, server_name)
    VALUES (schema, name, identity, srvname)
    ON CONFLICT (schema_name, table_name) DO UPDATE
    SET identity = EXCLUDED.identity,
        server_name = EXCLUDED.server_name;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table is refused';
