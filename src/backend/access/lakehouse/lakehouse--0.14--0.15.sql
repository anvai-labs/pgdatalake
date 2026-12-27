-- From 0.14 to 0.15 (2026-12-27): the settings in a managed table's row of
-- lakehouse.managed_tables (0.11 to 0.14) survive a logical dump and restore
-- (module 03).
--
-- The row is keyed by OID and is not dumped. The by-name record that pg_dump
-- carries had the identity and the server alone, so a restored table lost
-- its settings without a word: one staged by its row followed the session's
-- write mode again, and one with auto_publish was not drained.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.15'" to load this file. \quit

-- NULL is "none set".
ALTER TABLE lakehouse.managed_table_attachments ADD COLUMN settings jsonb;

-- The settings a row holds, each by the name and with the text that
-- set_table_option takes; NULL where it holds none. The one list of them for
-- a dump: a new setting is added here.
CREATE FUNCTION lakehouse.table_row_settings(r lakehouse.managed_tables)
RETURNS jsonb LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp AS $$
    SELECT nullif(jsonb_strip_nulls(jsonb_build_object(
        'write_mode', r.write_mode,
        'auto_publish', CASE WHEN r.auto_publish THEN 'on'
                             WHEN NOT r.auto_publish THEN 'off' END,
        'publish_max_delay', r.publish_max_delay,
        'publish_target_bytes', r.publish_target_bytes,
        'target_file_size', r.target_file_size,
        'parquet_compression', r.parquet_compression,
        'parquet_row_group_size', r.parquet_row_group_size,
        'parquet_row_group_rows', r.parquet_row_group_rows,
        'parquet_bloom_columns', r.parquet_bloom_columns,
        'parquet_bloom_fpp', r.parquet_bloom_fpp)), '{}'::jsonb)
$$;
COMMENT ON FUNCTION lakehouse.table_row_settings(lakehouse.managed_tables) IS
    'the settings a managed table''s row holds, by the names lakehouse.set_table_option takes; NULL for none (module 03)';

-- Every table that has settings before this version.
UPDATE lakehouse.managed_table_attachments a
   SET settings = lakehouse.table_row_settings(m)
  FROM lakehouse.managed_tables m
  JOIN pg_catalog.pg_class c ON c.oid = m.relid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE a.schema_name = n.nspname AND a.table_name = c.relname
   AND lakehouse.table_row_settings(m) IS NOT NULL;

-- An update of the settings is copied to the record, whoever makes it. The
-- publisher's updates of the row change none and do not fire it. An INSERT
-- does not either: after a restore the new row is empty and the record holds
-- what the row is to get.
CREATE FUNCTION lakehouse.record_table_settings() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    now_named record;
    was_named record;
BEGIN
    -- A rename of the schema, or of a partitioned table, moves the record
    -- without a lock that the caller waits for. The UPDATE then waits for
    -- the record and finds it under another name: look the name up again.
    LOOP
        SELECT n.nspname, c.relname INTO now_named
          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = NEW.relid;
        EXIT WHEN NOT FOUND OR now_named IS NOT DISTINCT FROM was_named;
        UPDATE lakehouse.managed_table_attachments a
           SET settings = lakehouse.table_row_settings(NEW)
         WHERE a.schema_name = now_named.nspname AND a.table_name = now_named.relname;
        EXIT WHEN FOUND;
        was_named := now_named;
    END LOOP;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lakehouse.record_table_settings() FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.record_table_settings() IS
    'copies the settings of a managed table''s row to its by-name record, which pg_dump carries (module 03)';

CREATE TRIGGER record_table_settings
    AFTER UPDATE ON lakehouse.managed_tables
    FOR EACH ROW
    WHEN (lakehouse.table_row_settings(OLD) IS DISTINCT FROM lakehouse.table_row_settings(NEW))
    EXECUTE FUNCTION lakehouse.record_table_settings();

-- Set a restored table's settings, each through set_table_option and so with
-- its checks and locks. One that is refused, or whose name this version does
-- not know, fails the call: a table that lost a setting looks like any other.
CREATE FUNCTION lakehouse.restore_table_settings(target regclass, settings jsonb)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    s record;
    message text;
    state text;
BEGIN
    -- write_mode first: it takes the strongest lock
    FOR s IN SELECT e.key, e.value FROM jsonb_each_text(settings) e
              ORDER BY e.key <> 'write_mode', e.key
    LOOP
        BEGIN
            IF s.key IN ('publish_max_delay', 'publish_target_bytes') THEN
                -- The value is checked alone. Beside a table option it can
                -- turn both rules off, which set_table_option refuses and
                -- ALTER TABLE does not: the table comes back as it was. The
                -- reset checks the caller and takes the locks.
                IF s.key = 'publish_max_delay' THEN
                    PERFORM lakehouse.check_table_publish_options(NULL, s.value, NULL);
                ELSE
                    PERFORM lakehouse.check_table_publish_options(NULL, NULL, s.value);
                END IF;
                PERFORM lakehouse.set_table_option(target, s.key, NULL);
                EXECUTE format('UPDATE lakehouse.managed_tables SET %I = $1 WHERE relid = $2', s.key)
                    USING s.value, target;
            ELSE
                PERFORM lakehouse.set_table_option(target, s.key, s.value);
            END IF;
        EXCEPTION WHEN data_exception OR undefined_column OR datatype_mismatch THEN
            -- the value, the name, or a column that a value names: what the
            -- checks raise. Any other error is not the setting's.
            GET STACKED DIAGNOSTICS message = MESSAGE_TEXT, state = RETURNED_SQLSTATE;
            RAISE EXCEPTION 'setting "%" of table % cannot be restored: %', s.key, target, message
                USING ERRCODE = state,
                      DETAIL = 'The table''s record carries it from the database that was dumped.',
                      HINT = (SELECT format('To go on without it, a role that may write the table''s record takes it out: UPDATE lakehouse.managed_table_attachments SET settings = settings - %L WHERE schema_name = %L AND table_name = %L;',
                                            s.key, n.nspname, c.relname)
                                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                               WHERE c.oid = target);
        END;
    END LOOP;
    -- A staged table reads the lake through its recorded base, which is not
    -- in a dump. Without this the table would just look empty.
    IF settings->>'write_mode' = 'staged' AND NOT EXISTS (
        SELECT 1 FROM pg_class c, unnest(c.reloptions) o
         WHERE c.oid = target AND o = 'write_mode=cow') THEN
        RAISE WARNING 'table % is staged and reads none of the lake''s rows until its base is recorded', target
            USING HINT = format('SELECT lakehouse.adopt_base(%L);', target);
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.restore_table_settings(regclass, jsonb) IS
    'set the settings that a managed table''s by-name record carried through a dump, each through lakehouse.set_table_option; called by reattach_dumped_tables and attach_table (module 03)';

-- The function of 0.1 under the search_path it has had since, with the settings.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
    kind "char";
    held jsonb;
    recorded jsonb;
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    IF identity IS NULL THEN
        RAISE EXCEPTION 'an identity must be named'
            USING ERRCODE = '22023';
    END IF;
    IF server IS NULL THEN
        RAISE EXCEPTION 'a server must be named'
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
        snapshot_id = EXCLUDED.snapshot_id
    RETURNING lakehouse.table_row_settings(mt) INTO held;
    -- A row without settings beside a record that has some for the same
    -- identity: the table was restored from a dump, and gets them back.
    IF held IS NULL THEN
        SELECT a.settings INTO recorded
          FROM lakehouse.managed_table_attachments a
         WHERE a.schema_name = schema AND a.table_name = name
           AND a.identity = attach_table.identity;
    END IF;
    -- the same facts by name, for a logical dump (module 03)
    INSERT INTO lakehouse.managed_table_attachments
        (schema_name, table_name, identity, server_name, settings)
    VALUES (schema, name, identity, srvname, held)
    ON CONFLICT (schema_name, table_name) DO UPDATE
    SET identity = EXCLUDED.identity,
        server_name = EXCLUDED.server_name,
        settings = EXCLUDED.settings;
    IF recorded IS NOT NULL THEN
        PERFORM lakehouse.restore_table_settings(target, recorded);
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table, and a relation that is not a table, are refused. The settings that the record carried through a dump for this identity are set again';

COMMENT ON TABLE lakehouse.managed_table_attachments IS
    'the managed tables'' identities and row settings by name (module 03): what pg_dump carries of an attach row, for lakehouse.reattach_dumped_tables() after a restore';
COMMENT ON FUNCTION lakehouse.reattach_dumped_tables(text) IS
    'after a logical restore (module 03): rebuild every managed table''s attach row, with its settings, from the by-name record pg_dump carried, for the tables the caller owns; returns how many. A setting that is refused fails the call. Rotates the ledger identity when the ledger has produced no segment (a restored database publishes as a new ledger). A NULL server keeps each record''s server; a name overrides it';
