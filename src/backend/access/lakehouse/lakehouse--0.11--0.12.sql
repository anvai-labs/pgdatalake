-- From 0.11 to 0.12 (2026-12-26): a managed table's writer options can be set
-- in its row of lakehouse.managed_tables, beside its publish options (0.11).
--
-- The four are the table options of the same names (doc 02): where a table
-- has both, its option wins, and the row wins over the table's Iceberg
-- property and the fallback.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.12'" to load this file. \quit

-- NULL is "not set". Each text is what the option holds.
ALTER TABLE lakehouse.managed_tables
    ADD COLUMN target_file_size text,
    ADD COLUMN parquet_compression text,
    ADD COLUMN parquet_row_group_size text,
    ADD COLUMN parquet_row_group_rows text;

-- What set_table_option calls before it writes one of the four: the value
-- gets the check that the table option gets. For the table's owner.
CREATE FUNCTION lakehouse.check_table_write_option(target regclass, name text, value text)
RETURNS void LANGUAGE c
SET search_path = pg_catalog, pg_temp
AS 'MODULE_PATHNAME', 'pg_lakehouse_check_table_write_option';
COMMENT ON FUNCTION lakehouse.check_table_write_option(regclass, text, text) IS
    'check a writer setting a managed table''s row would hold; raises where the table option of that name would (doc 02)';

-- The function of 0.11, with the four writer settings. A NULL value resets.
CREATE OR REPLACE FUNCTION lakehouse.set_table_option(target regclass, name text, value text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    new_auto boolean;
    new_delay text;
    new_bytes text;
    writer boolean;
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    IF name IS NULL THEN
        RAISE EXCEPTION 'a setting must be named'
            USING ERRCODE = '22023';
    END IF;
    writer := name IN ('target_file_size', 'parquet_compression',
                       'parquet_row_group_size', 'parquet_row_group_rows');
    IF NOT writer AND name NOT IN ('auto_publish', 'publish_max_delay', 'publish_target_bytes') THEN
        RAISE EXCEPTION 'unrecognized table setting "%"', name
            USING ERRCODE = '22023',
                  HINT = 'The settings are auto_publish, publish_max_delay, publish_target_bytes, target_file_size, parquet_compression, parquet_row_group_size and parquet_row_group_rows.';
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
    ELSIF name = 'publish_target_bytes' THEN
        new_bytes := value;
    END IF;
    -- The opt-in and a reset are checked without the two publish values: a
    -- table can always be taken from the worker, and a reset turns no rule
    -- off. Every path checks that the table exists and that its owner asks.
    IF writer AND value IS NOT NULL THEN
        PERFORM lakehouse.check_table_write_option(target, name, value);
    ELSIF writer OR name = 'auto_publish' OR value IS NULL THEN
        PERFORM lakehouse.check_table_publish_options(target, NULL, NULL);
    ELSE
        PERFORM lakehouse.check_table_publish_options(target, new_delay, new_bytes);
    END IF;
    UPDATE lakehouse.managed_tables m
       SET auto_publish = new_auto,
           publish_max_delay = new_delay,
           publish_target_bytes = new_bytes,
           target_file_size = CASE WHEN name = 'target_file_size' THEN value ELSE m.target_file_size END,
           parquet_compression = CASE WHEN name = 'parquet_compression' THEN value ELSE m.parquet_compression END,
           parquet_row_group_size = CASE WHEN name = 'parquet_row_group_size' THEN value ELSE m.parquet_row_group_size END,
           parquet_row_group_rows = CASE WHEN name = 'parquet_row_group_rows' THEN value ELSE m.parquet_row_group_rows END
     WHERE m.relid = target;
END $$;
COMMENT ON FUNCTION lakehouse.set_table_option(regclass, text, text) IS
    'set a publish setting (auto_publish, publish_max_delay, publish_target_bytes) or a writer setting (target_file_size, parquet_compression, parquet_row_group_size, parquet_row_group_rows) of an attached managed table in its row of lakehouse.managed_tables, or reset it with NULL; the table''s own option of the same name wins (module 04c, doc 02)';
