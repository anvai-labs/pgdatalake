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
-- from a role that may not read it. The view keeps its answer to the end of
-- the transaction, so a worker started in the same one is missed, and one that
-- has just failed is missed until it restarts after 30 seconds.
--
-- A server has one publisher. Where it is another database's, the advice says
-- what naming this one instead would end. The mode is not looked at: it can
-- change later, and a direct (cow) table has no rows that wait.
CREATE FUNCTION lakehouse.warn_without_publisher() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    serves name[] := ARRAY(SELECT a.datname FROM pg_stat_activity a
                            WHERE a.backend_type = 'lakehouse publisher');
    other text := coalesce(serves[1]::text, nullif(current_setting('lakehouse.publish_database', true), ''));
    what text;
    todo text;
BEGIN
    IF current_database() = ANY (serves) THEN
        RETURN NULL;
    END IF;
    IF serves[1] IS NULL AND current_setting('lakehouse.publisher_enabled', true) = 'off' THEN
        what := 'lakehouse.publisher_enabled is off.';
        todo := format('Set lakehouse.publisher_enabled = on and lakehouse.publish_database = %L, and restart the server.',
                       current_database());
    ELSIF other <> current_database() THEN
        what := format('The server has one publisher, and it is for database "%s".', other);
        todo := format('To move it here, which ends publication in "%s", set lakehouse.publish_database = %L and restart the server.',
                       other, current_database());
    ELSE
        what := 'The server has no publisher.';
        todo := format('Preload the library, set lakehouse.publish_database = %L and restart the server, or start one until the next restart: SELECT lakehouse.start_publisher().',
                       current_database());
    END IF;
    RAISE WARNING 'no publisher runs in database "%": rows staged in table % are not published by themselves',
        current_database(), NEW.relid::regclass
        USING DETAIL = what,
              HINT = todo || format(' SELECT lakehouse.publish_table(%L) publishes now.', NEW.relid::regclass);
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
