\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.42'" to load this file. \quit

-- Identity admission (module 03), from the reviews of #260.
--
-- A temporary table takes no identity from the writer either: an identity
-- named in WITH options is read there, and the rows staged through it
-- outlived the session that owned the table (the binary of this version
-- refuses them, at the first write).
--
-- attach_table gives an identity to a table only: a view, an index and a
-- toast relation were accepted, leaving an attach row keyed to a relation
-- that is not a table. And it names its refusals by SQLSTATE: a NULL target
-- is an invalid argument, a relation that is not a table the wrong object.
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
    kind "char";
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_catalog.pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    -- The names are the catalog's: a regclass renders a table off the search
    -- path schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    SELECT n.nspname, c.relname, c.relpersistence = 't', c.relkind
      INTO schema, name, is_temp, kind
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
    IF kind NOT IN ('r', 'p') THEN
        RAISE EXCEPTION 'a relation of kind "%" cannot take a lakehouse identity', kind
            USING ERRCODE = '42809',
                  DETAIL = 'An identity belongs to a table: relation kind "r", or "p" for a partitioned one.',
                  HINT = 'Name the table the relation belongs to.';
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
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table, and a relation that is not a table, are refused';
