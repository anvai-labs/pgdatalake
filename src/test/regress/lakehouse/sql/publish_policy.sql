-- When a staged table publishes (module 04c): the age and the size are set on
-- the table, on its foreign server or for the instance. Each is looked up on
-- its own, and the most specific source that sets it wins.
\set VERBOSITY terse
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE SERVER pp_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'w');
CREATE USER MAPPING FOR CURRENT_USER SERVER pp_srv OPTIONS (token 't');
CREATE TABLE pp (id bigint) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('pp', 'ns.pp', 'pp_srv');

-- nothing set: the instance decides both
SELECT * FROM lakehouse.publish_policy('pp');
-- the server sets one, and the other still comes from the instance
ALTER SERVER pp_srv OPTIONS (ADD publish_max_delay '6h');
SELECT * FROM lakehouse.publish_policy('pp');
-- the table sets the other: two values, two sources
ALTER TABLE pp SET (publish_target_bytes = '64MB');
SELECT * FROM lakehouse.publish_policy('pp');
-- the table wins over the server
ALTER TABLE pp SET (publish_max_delay = '20s');
SELECT * FROM lakehouse.publish_policy('pp');
-- a bare number is seconds, or kB
ALTER TABLE pp SET (publish_max_delay = 90, publish_target_bytes = 2048);
SELECT * FROM lakehouse.publish_policy('pp');
-- size alone, and age alone: off is NULL beside its source
ALTER TABLE pp SET (publish_max_delay = 'off');
SELECT * FROM lakehouse.publish_policy('pp');
ALTER TABLE pp SET (publish_max_delay = '1d', publish_target_bytes = 'OFF');
SELECT * FROM lakehouse.publish_policy('pp');
-- RESET falls back to the server, then to the instance
ALTER TABLE pp RESET (publish_max_delay, publish_target_bytes);
SELECT * FROM lakehouse.publish_policy('pp');
ALTER SERVER pp_srv OPTIONS (SET publish_max_delay 'off', ADD publish_target_bytes '1GB');
SELECT * FROM lakehouse.publish_policy('pp');
ALTER SERVER pp_srv OPTIONS (DROP publish_max_delay, DROP publish_target_bytes);
-- each value finds its own source: the table sets the age alone, and the
-- server sets the size alone
ALTER SERVER pp_srv OPTIONS (ADD publish_target_bytes '1GB');
ALTER TABLE pp SET (publish_max_delay = '20s');
SELECT * FROM lakehouse.publish_policy('pp');
ALTER TABLE pp RESET (publish_max_delay);
ALTER SERVER pp_srv OPTIONS (DROP publish_target_bytes);

-- refused when set, with the same words on a table and on a server
ALTER TABLE pp SET (publish_max_delay = 'soon');
ALTER TABLE pp SET (publish_max_delay = '10 parsecs');
ALTER TABLE pp SET (publish_max_delay = '4s');
ALTER TABLE pp SET (publish_max_delay = '31d');
ALTER TABLE pp SET (publish_max_delay = '');
ALTER TABLE pp SET (publish_target_bytes = '1023kB');
ALTER TABLE pp SET (publish_target_bytes = '5GB');
ALTER TABLE pp SET (publish_max_delay = 'off', publish_target_bytes = 'off');
ALTER TABLE pp SET (publish_max_delay = 'off');
ALTER TABLE pp SET (publish_target_bytes = 'off');
ALTER TABLE pp RESET (publish_max_delay);
ALTER SERVER pp_srv OPTIONS (ADD publish_max_delay '4s');
ALTER SERVER pp_srv OPTIONS (ADD publish_max_delay 'off', ADD publish_target_bytes 'off');
-- a foreign table and a user mapping have no publish policy
CREATE FOREIGN TABLE pp_f (id bigint) SERVER pp_srv OPTIONS (table 'ns.pp', publish_max_delay '1h');
ALTER USER MAPPING FOR CURRENT_USER SERVER pp_srv OPTIONS (ADD publish_max_delay '1h');
-- The publish options on a server are for the managed tables attached to it.
-- A foreign table on the same server does not read them: a read through that
-- server is not refused on use. It fails later, at the connection this test
-- does not have, and that failure is not looked at. (A write and an import
-- need a catalog to reach the same point: managed-dump-restore-check.py.)
ALTER SERVER pp_srv OPTIONS (ADD publish_max_delay '6h', ADD publish_target_bytes '64MB');
CREATE FOREIGN TABLE pp_ft (id bigint) SERVER pp_srv OPTIONS (table 'ns.pp');
DO $$
BEGIN
    BEGIN
        PERFORM count(*) FROM pp_ft;
    EXCEPTION WHEN OTHERS THEN
        IF SQLERRM LIKE '%publish_max_delay%' OR SQLERRM LIKE '%publish_target_bytes%'
        THEN RAISE 'refused on use by the server''s publish options: %', SQLERRM;
        END IF;
    END;
END $$;
SELECT * FROM lakehouse.publish_policy('pp');
ALTER SERVER pp_srv OPTIONS (DROP publish_max_delay, DROP publish_target_bytes);
DROP FOREIGN TABLE pp_ft;

-- off on two levels together: allowed, and the table is never due
ALTER SERVER pp_srv OPTIONS (ADD publish_max_delay 'off');
ALTER TABLE pp SET (publish_target_bytes = 'off');
SELECT * FROM lakehouse.publish_policy('pp');
SELECT lakehouse.publication_due('pp', '2000-01-01', 9223372036854775807) AS due;
ALTER TABLE pp RESET (publish_target_bytes);
ALTER SERVER pp_srv OPTIONS (DROP publish_max_delay);

-- the rule, on its bounds: age alone, size alone, and either
CREATE TEMP TABLE work (what text, age interval, bytes bigint);
INSERT INTO work VALUES ('young and small', '10 s', 1048575), ('old', '1 hour', 0),
    ('large', '0', 1048576), ('old and large', '1 hour', 1048576);
ALTER TABLE pp SET (publish_max_delay = '1min', publish_target_bytes = '1MB');
SELECT what, lakehouse.publication_due('pp', now() - age, bytes) AS due FROM work ORDER BY age, bytes;
ALTER TABLE pp SET (publish_max_delay = 'off');
SELECT what, lakehouse.publication_due('pp', now() - age, bytes) AS due FROM work ORDER BY age, bytes;
ALTER TABLE pp SET (publish_max_delay = '1min', publish_target_bytes = 'off');
SELECT what, lakehouse.publication_due('pp', now() - age, bytes) AS due FROM work ORDER BY age, bytes;
SELECT lakehouse.publication_due('pp', NULL, 1) AS null_age, lakehouse.publication_due(NULL, now(), 1) AS null_table;

-- the status view follows the table's policy and says where it comes from
ALTER TABLE pp SET (publish_max_delay = 'off', publish_target_bytes = '1MB', auto_publish = 'on');
INSERT INTO pp SELECT g FROM generate_series(1, 10) g;
SELECT relation, auto_publish, pending_rows, due, max_delay, max_delay_source, target_bytes, target_bytes_source
  FROM lakehouse.publication_status WHERE relation = 'pp'::regclass;

-- a relation that is no managed table, and one the caller may not read
CREATE TABLE pp_heap (id bigint);
SELECT * FROM lakehouse.publish_policy('pp_heap');
SELECT lakehouse.publication_due('pp_heap', '2000-01-01', 9223372036854775807) AS due;
CREATE ROLE regress_pp_reader;
GRANT USAGE ON SCHEMA lakehouse TO regress_pp_reader;
SET ROLE regress_pp_reader;
SELECT * FROM lakehouse.publish_policy('pp');
SELECT lakehouse.publication_due('pp', '2000-01-01', 9223372036854775807) AS due;
RESET ROLE;
GRANT SELECT ON pp TO regress_pp_reader;
SET ROLE regress_pp_reader;
SELECT * FROM lakehouse.publish_policy('pp');
SELECT lakehouse.publication_due('pp', '2000-01-01', 9223372036854775807) AS due;
RESET ROLE;

-- the options are copied before their catalog entry is let go: with every
-- cache discarded at every chance (a build that can), the answer is the same
SELECT set_config('debug_discard_caches', least(max_val::int, 1)::text, false) IS NOT NULL AS discard
  FROM pg_settings WHERE name = 'debug_discard_caches';
SELECT * FROM lakehouse.publish_policy('pp');
SELECT lakehouse.table_auto_publish('pp') AS auto_publish;
RESET debug_discard_caches;

-- a table that names its endpoint itself has no server: it asks the instance
CREATE TABLE pp_own (id bigint) USING lakehouse
    WITH (write_mode = 'staged', "table" = 'ns.own', endpoint = 'http://127.0.0.1:9');
SELECT max_delay_source, target_bytes_source FROM lakehouse.publish_policy('pp_own');

-- a stored value that no longer parses: no policy, no error, and the other
-- tables are unaffected
SET allow_system_table_mods = on;
UPDATE pg_class SET reloptions = ARRAY['write_mode=staged', 'auto_publish=on', 'publish_max_delay=soon']
 WHERE oid = 'pp_own'::regclass;
RESET allow_system_table_mods;
SELECT * FROM lakehouse.publish_policy('pp_own');
SELECT max_delay_source, target_bytes_source FROM lakehouse.publish_policy('pp');

DROP TABLE pp, pp_own, pp_heap;
DROP OWNED BY regress_pp_reader;
DROP ROLE regress_pp_reader;
DROP USER MAPPING FOR CURRENT_USER SERVER pp_srv;
DROP SERVER pp_srv;
