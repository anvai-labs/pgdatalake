-- From 0.15 to 0.16 (2026-12-28): a warning where auto_publish is turned on in
-- a managed table's row and no publisher serves the database (module 04c).
--
-- The worker serves the one database that lakehouse.publish_database names,
-- and only where the library is preloaded. In any other database the setting
-- was taken without a word, and the table's rows stayed in PostgreSQL.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.16'" to load this file. \quit

-- Asks for the worker, not for the settings: one that start_publisher()
-- started counts, and a setting that nothing reads for want of the preload
-- does not. SECURITY DEFINER because pg_stat_activity hides the worker's type
-- from a role that may not read it. A worker that has just failed restarts
-- after 30 seconds, and is missed until then.
CREATE FUNCTION lakehouse.warn_without_publisher() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE backend_type = 'lakehouse publisher'
                      AND datname = current_database()) THEN
        RAISE WARNING 'no publisher runs in database "%": the rows of table % are not published by themselves',
            current_database(), NEW.relid::regclass
            USING HINT = format('Preload the library, set lakehouse.publish_database = %L and restart the server. SELECT lakehouse.publish_table(%L) publishes now.',
                                current_database(), NEW.relid::regclass);
    END IF;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION lakehouse.warn_without_publisher() FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.warn_without_publisher() IS
    'warns when auto_publish is turned on in a managed table''s row and no publisher runs in this database (module 04c)';

CREATE TRIGGER warn_without_publisher
    AFTER UPDATE OF auto_publish ON lakehouse.managed_tables
    FOR EACH ROW
    WHEN (NEW.auto_publish AND OLD.auto_publish IS NOT TRUE)
    EXECUTE FUNCTION lakehouse.warn_without_publisher();
