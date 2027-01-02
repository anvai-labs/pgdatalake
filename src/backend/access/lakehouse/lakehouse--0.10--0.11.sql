-- From 0.10 to 0.11 (2026-12-26): a managed table's publish options can be
-- set in its row of lakehouse.managed_tables (module 04c).
--
-- A table option (ALTER TABLE ... SET) needs the fork's table access method
-- options. The row needs none, so the stock managed package can use it. Where
-- a table has both, its option wins.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.11'" to load this file. \quit

-- NULL is "not set". The two texts are what an option holds: an amount with
-- an optional unit, or "off".
ALTER TABLE lakehouse.managed_tables
    ADD COLUMN auto_publish boolean,
    ADD COLUMN publish_max_delay text,
    ADD COLUMN publish_target_bytes text;

-- What set_table_option calls before it writes: both texts are parsed and
-- checked together, and the table is checked as one object, with its WITH
-- option where it has one. For the table's owner.
CREATE FUNCTION lakehouse.check_table_publish_options(
    target regclass, publish_max_delay text, publish_target_bytes text)
RETURNS void LANGUAGE c
SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'pg_lakehouse_check_table_publish_options';
COMMENT ON FUNCTION lakehouse.check_table_publish_options(regclass, text, text) IS
    'check the publish settings a managed table''s row would hold, together with the table''s own options; raises where they are not valid (module 04c)';

-- Set one publish setting of an attached managed table, or reset it with a
-- NULL value. The caller owns the table and may write
-- lakehouse.managed_tables, as lakehouse.attach_table requires.
CREATE FUNCTION lakehouse.set_table_option(target regclass, name text, value text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    new_auto boolean;
    new_delay text;
    new_bytes text;
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    IF name IS NULL THEN
        RAISE EXCEPTION 'a setting must be named'
            USING ERRCODE = '22023';
    END IF;
    IF name NOT IN ('auto_publish', 'publish_max_delay', 'publish_target_bytes') THEN
        RAISE EXCEPTION 'unrecognized table setting "%"', name
            USING ERRCODE = '22023',
                  HINT = 'The settings are auto_publish, publish_max_delay and publish_target_bytes.';
    END IF;
    IF value = '' THEN
        RAISE EXCEPTION 'setting "%" cannot be empty', name
            USING ERRCODE = '22023',
                  HINT = 'A NULL value resets it.';
    END IF;
    SELECT m.auto_publish, m.publish_max_delay, m.publish_target_bytes
      INTO new_auto, new_delay, new_bytes
      FROM lakehouse.managed_tables m
     WHERE m.relid = target
       FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'table % has no row in lakehouse.managed_tables', target::text
            USING ERRCODE = '55000',
                  HINT = 'Attach it with lakehouse.attach_table first. A table that names its identity in its own options takes these as options too: ALTER TABLE ... SET.';
    END IF;
    IF name = 'auto_publish' THEN
        IF value NOT IN ('on', 'off') THEN
            RAISE EXCEPTION 'invalid auto_publish "%" (on|off)', value
                USING ERRCODE = '22023';
        END IF;
        new_auto := value = 'on';
    ELSIF name = 'publish_max_delay' THEN
        new_delay := value;
    ELSE
        new_bytes := value;
    END IF;
    -- The opt-in and a reset are checked without the two values: a table can
    -- always be taken from the worker, and a reset turns no rule off.
    IF name = 'auto_publish' OR value IS NULL THEN
        PERFORM lakehouse.check_table_publish_options(target, NULL, NULL);
    ELSE
        PERFORM lakehouse.check_table_publish_options(target, new_delay, new_bytes);
    END IF;
    UPDATE lakehouse.managed_tables m
       SET auto_publish = new_auto,
           publish_max_delay = new_delay,
           publish_target_bytes = new_bytes
     WHERE m.relid = target;
END $$;
COMMENT ON FUNCTION lakehouse.set_table_option(regclass, text, text) IS
    'set auto_publish, publish_max_delay or publish_target_bytes of an attached managed table in its row of lakehouse.managed_tables, or reset it with NULL; the table''s own option of the same name wins (module 04c)';

-- The opt-in has two places now.
COMMENT ON FUNCTION lakehouse.table_auto_publish(regclass) IS
    'true when the publisher worker may drain this table on its own cycle: WITH (auto_publish = on), or auto_publish set by lakehouse.set_table_option where the table has no such option; manual publish_staged never consults it';
COMMENT ON FUNCTION lakehouse.legacy_publish_pending(regclass) IS
    'true when the publisher worker''s discovery would select the table: unpublished legacy rows, not under bound capture, opted in by its option or its row (spec 15 section 4.3.2)';
