-- The extension's queries on its own tables use a fixed search_path: the
-- session's does not apply to them, and it is as it was afterwards.
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE SERVER path_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER path_srv OPTIONS (token 'owner-token');
CREATE TABLE path_t (id int, val text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('path_t', 'ns.path_t', 'path_srv');
INSERT INTO path_t VALUES (1, 'a'), (2, 'b');
-- a publish that recorded no snapshot: a read then asks the ledger for its base,
-- and a count reads the table
INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count, published)
    VALUES ('path_t'::regclass, '[]', 0, true);
CREATE VIEW path_v AS SELECT * FROM path_t;

CREATE ROLE path_reader NOLOGIN;
CREATE ROLE path_writer NOLOGIN;
GRANT USAGE ON SCHEMA public TO path_reader, path_writer;
GRANT USAGE ON FOREIGN SERVER path_srv TO path_writer;
CREATE USER MAPPING FOR path_writer SERVER path_srv OPTIONS (token 'writer-token');
GRANT SELECT ON path_v TO path_reader;
CREATE TABLE path_w (id int, val text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('path_w', 'ns.path_w', 'path_srv');
ALTER TABLE path_w OWNER TO path_writer;
CREATE SCHEMA path_trap AUTHORIZATION path_reader;
GRANT USAGE ON SCHEMA path_trap TO path_writer;
-- what a role needs to write and publish its own staged table
GRANT USAGE ON SCHEMA lakehouse TO path_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON lakehouse.lakehouse_delta_segments TO path_writer;

SET ROLE path_reader;
DO $$
DECLARE
    t text[];
BEGIN
    FOREACH t SLICE 1 IN ARRAY ARRAY[['oid', 'integer'], ['oid', 'oid'], ['oid', 'bigint'], ['bigint', 'bigint'],
                                     ['uuid', 'uuid'], ['name', 'name'], ['text', 'text']]
    LOOP
        EXECUTE format('CREATE FUNCTION path_trap.eq(a %1$s, b %2$s) RETURNS boolean LANGUAGE plpgsql AS $f$
            BEGIN
                RAISE NOTICE ''trap: %1$s = %2$s'';
                RETURN a OPERATOR(pg_catalog.=) b;
            END $f$', t[1], t[2]);
        EXECUTE format('CREATE OPERATOR path_trap.= (FUNCTION = path_trap.eq, LEFTARG = %s, RIGHTARG = %s)', t[1], t[2]);
    END LOOP;
END $$;
CREATE FUNCTION path_trap.step(s bigint) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    RAISE NOTICE 'trap: count(*)';
    RETURN s + 1;
END $$;
CREATE FUNCTION path_trap.step(s bigint, v bigint) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    RAISE NOTICE 'trap: max';
    RETURN v;
END $$;
CREATE FUNCTION path_trap.step(s bigint, v integer) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    RAISE NOTICE 'trap: sum';
    RETURN v;
END $$;
CREATE AGGREGATE path_trap.count(*) (SFUNC = path_trap.step, STYPE = bigint, INITCOND = '0');
CREATE AGGREGATE path_trap.max(bigint) (SFUNC = path_trap.step, STYPE = bigint, INITCOND = '0');
CREATE AGGREGATE path_trap.sum(integer) (SFUNC = path_trap.step, STYPE = bigint, INITCOND = '0');

-- the operators above are found first
SET search_path = path_trap, pg_catalog, public;
SELECT 1::oid = 1 AS trapped;

-- a grantee of a view reads the table through it
SELECT id, val FROM path_v ORDER BY id;
SELECT pg_catalog.count(*) FROM path_v;
-- and so do parallel workers, which claim segments by their ids (a machine
-- with fewer than three CPUs reads serially, so no plan is shown)
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET enable_seqscan = off;
SET parallel_leader_participation = off;
SELECT id, val FROM path_v ORDER BY id;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;
RESET enable_seqscan;
RESET parallel_leader_participation;
SHOW search_path;

-- the owner of a table: write, read, count, a column change that is refused,
-- and a publish, an adoption and a truncate that find no catalog
RESET ROLE;
SET ROLE path_writer;
INSERT INTO path_w VALUES (1, 'a');
SELECT id FROM path_w;
SELECT pg_catalog.count(*) FROM path_w;
-- errors show their code alone: the text names the catalog's address
\set VERBOSITY sqlstate
ALTER TABLE path_w ADD COLUMN more int;
ALTER TABLE path_w SET (write_mode = 'cow');
SELECT lakehouse.publish_staged('path_w');
SELECT lakehouse.adopt_base('path_w');
TRUNCATE path_w;
SELECT id FROM path_w;
SHOW search_path;

-- a superuser with the same path counts, and publishes by hand
RESET ROLE;
SELECT pg_catalog.count(*) FROM path_t;
SELECT lakehouse.publish_staged('path_t');
\set VERBOSITY default
SHOW search_path;

RESET search_path;
SET client_min_messages = warning;
DROP VIEW path_v;
DROP TABLE path_t, path_w;
DROP SCHEMA path_trap CASCADE;
DROP SERVER path_srv CASCADE;
DROP OWNED BY path_reader, path_writer;
DROP ROLE path_reader, path_writer;
