-- A managed table's publish options in its row of lakehouse.managed_tables
-- (module 04c, extension 0.11): set by lakehouse.set_table_option, read where
-- the table has no option of the same name.
\set VERBOSITY terse
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE SERVER ts_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'w');
CREATE USER MAPPING FOR CURRENT_USER SERVER ts_srv OPTIONS (token 't');
CREATE TABLE ts (id bigint) USING lakehouse WITH (write_mode = 'staged');

-- a table without a row is refused
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
SELECT lakehouse.attach_table('ts', 'ns.ts', 'ts_srv');

-- nothing set: not opted in, and the instance decides both values
SELECT lakehouse.table_auto_publish('ts');
SELECT * FROM lakehouse.publish_policy('ts');

-- the row opts the table in, and out again
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
SELECT lakehouse.table_auto_publish('ts');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'off');
SELECT lakehouse.table_auto_publish('ts');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
-- the table's option wins over the row
ALTER TABLE ts SET (auto_publish = off);
SELECT lakehouse.table_auto_publish('ts');
ALTER TABLE ts RESET (auto_publish);
SELECT lakehouse.table_auto_publish('ts');
-- NULL resets the row
SELECT lakehouse.set_table_option('ts', 'auto_publish', NULL);
SELECT lakehouse.table_auto_publish('ts');

-- one value from the row, the other still from the instance
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '6h');
SELECT * FROM lakehouse.publish_policy('ts');
-- the row wins over the server
ALTER SERVER ts_srv OPTIONS (ADD publish_max_delay '20s', ADD publish_target_bytes '1GB');
SELECT * FROM lakehouse.publish_policy('ts');
-- the table's option wins over the row, value by value
ALTER TABLE ts SET (publish_max_delay = '90s');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', '64MB');
SELECT * FROM lakehouse.publish_policy('ts');
ALTER TABLE ts RESET (publish_max_delay);
SELECT * FROM lakehouse.publish_policy('ts');
-- off in the row ends the lookup: the server's value is not read
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', 'off');
SELECT * FROM lakehouse.publish_policy('ts');
-- a reset falls back to the server, then to the instance
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', NULL);
SELECT * FROM lakehouse.publish_policy('ts');
ALTER SERVER ts_srv OPTIONS (DROP publish_max_delay, DROP publish_target_bytes);
SELECT * FROM lakehouse.publish_policy('ts');

-- refused when set, with the words an option gets, and nothing is written
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', 'soon');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '4s');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', '5GB');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'maybe');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 't');
SELECT lakehouse.set_table_option('ts', 'auto_publish', ' on ');
SELECT lakehouse.check_table_publish_options(999999::regclass, NULL, NULL);
SELECT lakehouse.set_table_option('ts', 'no_such_setting', 'cow');
SELECT lakehouse.set_table_option('ts', NULL, 'on');
SELECT lakehouse.set_table_option(NULL, 'auto_publish', 'on');
SELECT auto_publish, publish_max_delay, publish_target_bytes
  FROM lakehouse.managed_tables WHERE relid = 'ts'::regclass;
-- one table does not turn both rules off: in the row alone, and in the row
-- beside an option
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', 'off');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', 'off');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
ALTER TABLE ts SET (publish_max_delay = 'off');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', 'off');
-- a value the option hides is still checked
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '4s');
ALTER TABLE ts RESET (publish_max_delay);
-- the mirror: the option's target off, the row's delay off
ALTER TABLE ts SET (publish_target_bytes = 'off');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', 'off');
ALTER TABLE ts RESET (publish_target_bytes);
-- nor behind an option: the row's two values are checked together, so a
-- reset of the option cannot leave the row with both off
ALTER TABLE ts SET (publish_max_delay = '10s');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', 'off');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', 'off');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
-- ALTER TABLE checks the options alone and can turn off the rule the row
-- left on. The table can still be taken from the worker, and either value
-- reset
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', 'off');
ALTER TABLE ts SET (publish_max_delay = 'off');
SELECT * FROM lakehouse.publish_policy('ts');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'off');
SELECT lakehouse.set_table_option('ts', 'auto_publish', NULL);
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', NULL);
-- but no new value that leaves both off
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', 'off');
ALTER TABLE ts RESET (publish_max_delay);
SELECT * FROM lakehouse.publish_policy('ts');

-- the four writer settings (extension 0.12): each takes what the table option
-- of its name takes, and refuses with its words. The publish settings stay
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '2h');
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', '64MB');
SELECT lakehouse.set_table_option('ts', 'target_file_size', '64MB');
SELECT lakehouse.set_table_option('ts', 'parquet_compression', 'snappy');
SELECT lakehouse.set_table_option('ts', 'parquet_row_group_size', '8MB');
SELECT lakehouse.set_table_option('ts', 'parquet_row_group_rows', '5000');
SELECT lakehouse.set_table_option('ts', 'target_file_size', '31MB');
SELECT lakehouse.set_table_option('ts', 'target_file_size', 'big');
SELECT lakehouse.set_table_option('ts', 'parquet_compression', 'bogus');
SELECT lakehouse.set_table_option('ts', 'parquet_row_group_size', '129MB');
SELECT lakehouse.set_table_option('ts', 'parquet_row_group_rows', '0');
SELECT lakehouse.set_table_option('ts', 'parquet_row_group_rows', '1e3');
SELECT lakehouse.set_table_option('ts', 'parquet_compression', '');
SELECT lakehouse.check_table_write_option('ts', 'write_mode', 'cow');
SELECT lakehouse.check_table_write_option('ts', 'target_file_size', NULL);
SELECT lakehouse.check_table_write_option(999999::regclass, 'target_file_size', '64MB');
-- a refusal wrote nothing, and the publish settings are untouched
SELECT auto_publish, publish_max_delay, publish_target_bytes,
       target_file_size, parquet_compression, parquet_row_group_size, parquet_row_group_rows
  FROM lakehouse.managed_tables WHERE relid = 'ts'::regclass;
-- NULL resets one and leaves the others
SELECT lakehouse.set_table_option('ts', 'parquet_compression', NULL);
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', '6h');
SELECT auto_publish, publish_max_delay, publish_target_bytes, target_file_size, parquet_compression, parquet_row_group_size, parquet_row_group_rows
  FROM lakehouse.managed_tables WHERE relid = 'ts'::regclass;
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
SELECT lakehouse.set_table_option('ts', 'publish_target_bytes', NULL);
SELECT lakehouse.set_table_option('ts', 'auto_publish', NULL);

-- for the table's owner: a new value, a reset and the opt-in alike
CREATE ROLE ts_other;
GRANT USAGE ON SCHEMA lakehouse TO ts_other;
GRANT SELECT, UPDATE ON lakehouse.managed_tables TO ts_other;
SET ROLE ts_other;
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'on');
SELECT lakehouse.set_table_option('ts', 'publish_max_delay', NULL);
SELECT lakehouse.set_table_option('ts', 'target_file_size', '128MB');
SELECT lakehouse.set_table_option('ts', 'target_file_size', NULL);
SELECT lakehouse.check_table_publish_options('ts', NULL, NULL);
SELECT lakehouse.check_table_write_option('ts', 'target_file_size', '64MB');
RESET ROLE;
SELECT target_file_size FROM lakehouse.managed_tables WHERE relid = 'ts'::regclass;
REVOKE ALL ON lakehouse.managed_tables FROM ts_other;
REVOKE USAGE ON SCHEMA lakehouse FROM ts_other;
DROP ROLE ts_other;

-- a stored value that no longer parses, which only a write past the function
-- leaves: the table's policy reads as "none", as for a damaged option
UPDATE lakehouse.managed_tables SET publish_max_delay = 'soon' WHERE relid = 'ts'::regclass;
SELECT * FROM lakehouse.publish_policy('ts');
-- and the table can still be taken from the worker
SELECT lakehouse.set_table_option('ts', 'auto_publish', 'off');
SELECT lakehouse.table_auto_publish('ts');
UPDATE lakehouse.managed_tables SET publish_max_delay = NULL WHERE relid = 'ts'::regclass;

-- the Bloom filter options (extension 0.14): the names are SQL identifiers, and
-- each has to be a column whose stored bytes are what an equality compares
CREATE TABLE ts_bloom (id bigint, n integer, t text, v varchar(9), c char(9), d date,
                       s smallint, "Mixed, ""x""" text, gone text) USING lakehouse;
ALTER TABLE ts_bloom DROP COLUMN gone;
SELECT lakehouse.attach_table('ts_bloom', 'ns.ts_bloom', 'ts_srv');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'ID, n,t , v,"Mixed, ""x"""');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '1e-3');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'id,,t');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', ' ');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'id, missing');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'gone');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'ctid');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'id, c');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 'd');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', 's');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', v)
  FROM unnest(ARRAY['0.0001', '.1']) v;
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '0.00009');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '0.11');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', 'nan');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '-0.01');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '0x1p-7');
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_fpp', '0.01%');
SELECT parquet_bloom_columns, parquet_bloom_fpp
  FROM lakehouse.managed_tables WHERE relid = 'ts_bloom'::regclass;
SELECT lakehouse.set_table_option('ts_bloom', 'parquet_bloom_columns', NULL);
SELECT parquet_bloom_columns, parquet_bloom_fpp
  FROM lakehouse.managed_tables WHERE relid = 'ts_bloom'::regclass;
-- as table options the same grammar, and the columns are asked by the writer
ALTER TABLE ts_bloom SET (parquet_bloom_columns = 'id, "Mixed, ""x"""', parquet_bloom_fpp = 0.05);
ALTER TABLE ts_bloom SET (parquet_bloom_columns = '');
ALTER TABLE ts_bloom SET (parquet_bloom_fpp = 1);
SELECT unnest(reloptions) FROM pg_class WHERE oid = 'ts_bloom'::regclass ORDER BY 1;
DROP TABLE ts_bloom;

-- write_mode in the row (extension 0.13): cow or staged. It is read where the
-- table has no option of that name, ahead of the session's
-- lakehouse.write_mode. The endpoint is dead, so only a staged table can be
-- written and read here: a staged row never asks the catalog
SHOW lakehouse.write_mode;
CREATE TABLE tw (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw', 'ns.tw', 'ts_srv');
SELECT lakehouse.set_table_option('tw', 'write_mode', 'bogus');
SELECT lakehouse.set_table_option('tw', 'write_mode', '');
SELECT lakehouse.set_table_option('tw', 'write_mode', 'STAGED');
SELECT lakehouse.check_table_write_mode(999999::regclass, 'staged');
SELECT lakehouse.check_table_write_mode(NULL, 'staged');
SELECT lakehouse.check_table_write_mode('pg_class', 'staged');
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw'::regclass;
SELECT lakehouse.set_table_option('tw', 'write_mode', 'staged');
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw'::regclass;
-- staged by its row alone, in a session in cow mode: the insert goes to the
-- ledger, and a scan, count(*) and ANALYZE read the rows that wait there
INSERT INTO tw SELECT g FROM generate_series(1, 3) g;
SELECT count(*) AS pending_segments FROM lakehouse.lakehouse_delta_segments
 WHERE relid = 'tw'::regclass AND NOT published;
SELECT id FROM tw ORDER BY id;
SELECT count(*) FROM tw;
SELECT sum(id) FROM tw;
ANALYZE tw;
SELECT reltuples FROM pg_class WHERE oid = 'tw'::regclass;
-- and so do parallel workers (a machine with fewer than three CPUs reads
-- serially)
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET enable_seqscan = off;
SET parallel_leader_participation = off;
SELECT id FROM tw ORDER BY id;
SELECT sum(id) FROM tw;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;
RESET enable_seqscan;
RESET parallel_leader_participation;
-- another session, in cow mode too, reads them
\! psql -XqAt -d regression_lakehouse -c "SELECT 'other_session_rows=' || count(id) FROM tw; SHOW lakehouse.write_mode;"
-- the rows wait under the staged mode: a change away from it is refused, and
-- so is a reset, which would hand the table to each session's setting
SELECT lakehouse.set_table_option('tw', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw', 'write_mode', NULL);
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw'::regclass;
-- the value it has is no change, and the other settings are free
SELECT lakehouse.set_table_option('tw', 'write_mode', 'staged');
SELECT lakehouse.set_table_option('tw', 'target_file_size', '64MB');
SELECT lakehouse.set_table_option('tw', 'target_file_size', NULL);
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw'::regclass;
-- a cursor of the session's own that is open on the table would go on in
-- the mode it began in: refused, whatever the value
BEGIN;
DECLARE tw_cur CURSOR FOR SELECT id FROM tw;
FETCH 1 FROM tw_cur;
SELECT lakehouse.set_table_option('tw', 'write_mode', 'staged');
ROLLBACK;
SELECT lakehouse.set_table_option('tw', 'write_mode', 'staged') FROM tw LIMIT 1;
-- the table's option wins over the row. The row still may not leave staged
-- while rows wait: a reset of the option falls to it
ALTER TABLE tw SET (write_mode = 'staged');
SELECT lakehouse.set_table_option('tw', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw', 'write_mode', NULL);
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw'::regclass;
SELECT id FROM tw ORDER BY id;
-- with staged in the row, a reset of the option changes nothing and is
-- allowed
ALTER TABLE tw RESET (write_mode);
SELECT id FROM tw ORDER BY id;
-- an option of cow hides the row's staged: refused while rows wait
ALTER TABLE tw SET (write_mode = 'cow');
-- a row that said cow before the table got the option and its rows: a reset
-- of the option would fall to the row's cow and is refused. The row keeps the
-- value it has or goes to staged, and then the reset is allowed
CREATE TABLE tw_opt (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw_opt', 'ns.tw_opt', 'ts_srv');
SELECT lakehouse.set_table_option('tw_opt', 'write_mode', 'cow');
ALTER TABLE tw_opt SET (write_mode = 'staged');
INSERT INTO tw_opt VALUES (1), (2);
ALTER TABLE tw_opt RESET (write_mode);
SELECT lakehouse.set_table_option('tw_opt', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw_opt', 'write_mode', NULL);
SELECT lakehouse.set_table_option('tw_opt', 'write_mode', 'staged');
ALTER TABLE tw_opt RESET (write_mode);
SELECT id FROM tw_opt ORDER BY id;
DROP TABLE tw_opt;
-- a transaction that has written rows in one mode cannot give the table
-- another
CREATE TABLE tw_own (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw_own', 'ns.tw_own', 'ts_srv');
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'staged');
BEGIN;
INSERT INTO tw_own VALUES (1);
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'cow');
ROLLBACK;
-- under an option the mode would not change, and the transaction's own rows
-- count as waiting
ALTER TABLE tw_own SET (write_mode = 'staged');
BEGIN;
INSERT INTO tw_own VALUES (1);
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'cow');
ROLLBACK;
-- rows the transaction staged do not stop a reset that falls to staged in
-- the row
BEGIN;
INSERT INTO tw_own VALUES (1);
ALTER TABLE tw_own RESET (write_mode);
SELECT id FROM tw_own;
ROLLBACK;
-- under the option staged the row cannot leave staged, also when nothing
-- waits: a reset of the option that has read the row relies on it. The way
-- to another value is to reset the option first
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw_own', 'write_mode', NULL);
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'staged');
ALTER TABLE tw_own RESET (write_mode);
-- under the option cow the row is free while nothing waits
ALTER TABLE tw_own SET (write_mode = 'cow');
SELECT lakehouse.set_table_option('tw_own', 'write_mode', NULL);
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'staged');
ALTER TABLE tw_own RESET (write_mode);
SELECT lakehouse.set_table_option('tw_own', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw_own', 'write_mode', NULL);

-- a table that has grown since its last ANALYZE: the count that sizes the
-- sample comes from the same rows
CREATE TABLE tw_grow (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw_grow', 'ns.tw_grow', 'ts_srv');
SELECT lakehouse.set_table_option('tw_grow', 'write_mode', 'staged');
INSERT INTO tw_grow SELECT g FROM generate_series(1, 1000) g;
ANALYZE tw_grow;
SELECT reltuples FROM pg_class WHERE oid = 'tw_grow'::regclass;
INSERT INTO tw_grow SELECT g FROM generate_series(1001, 3000) g;
ANALYZE tw_grow;
SELECT reltuples FROM pg_class WHERE oid = 'tw_grow'::regclass;
DROP TABLE tw_grow;
-- rows that a session in staged mode wrote to a table whose row holds
-- nothing: a reset is no change and passes, cow is refused
CREATE TABLE tw_sess (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw_sess', 'ns.tw_sess', 'ts_srv');
SET lakehouse.write_mode = 'staged';
INSERT INTO tw_sess VALUES (1);
RESET lakehouse.write_mode;
SELECT lakehouse.set_table_option('tw_sess', 'write_mode', NULL);
SELECT lakehouse.set_table_option('tw_sess', 'write_mode', 'cow');
SELECT lakehouse.set_table_option('tw_sess', 'write_mode', 'staged');
SELECT count(id) FROM tw_sess;
DROP TABLE tw_sess;

-- a table with nothing waiting is free to change, and a prepared statement
-- follows the row: its count comes from the ledger while the row says
-- staged, and asks the catalog, which is dead here, once it says cow
CREATE TABLE tw_free (id bigint) USING lakehouse;
SELECT lakehouse.attach_table('tw_free', 'ns.tw_free', 'ts_srv');
SELECT lakehouse.set_table_option('tw_free', 'write_mode', 'staged');
PREPARE tw_count AS SELECT count(*) FROM tw_free;
PREPARE tw_scan AS SELECT count(id) FROM tw_free;
EXECUTE tw_count;
EXECUTE tw_scan;
SELECT lakehouse.set_table_option('tw_free', 'write_mode', 'cow');
DO $$
DECLARE
    count_state text := 'answered';
    scan_state text := 'answered';
BEGIN
    BEGIN
        EXECUTE 'EXECUTE tw_count';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS count_state = RETURNED_SQLSTATE;
    END;
    BEGIN
        EXECUTE 'EXECUTE tw_scan';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'cow_in_row_count=% cow_in_row_scan=%', count_state, scan_state;
END $$;
SELECT lakehouse.set_table_option('tw_free', 'write_mode', NULL);
-- not set: the session decides, as before
SET lakehouse.write_mode = 'staged';
EXECUTE tw_count;
EXECUTE tw_scan;
-- cow in the row wins over a session in staged mode
SELECT lakehouse.set_table_option('tw_free', 'write_mode', 'cow');
DO $$
DECLARE
    scan_state text := 'answered';
BEGIN
    BEGIN
        EXECUTE 'EXECUTE tw_scan';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'cow_in_row_staged_session_scan=%', scan_state;
END $$;
RESET lakehouse.write_mode;
DEALLOCATE tw_count;
DEALLOCATE tw_scan;

-- for the table's owner
CREATE ROLE tw_other;
GRANT USAGE ON SCHEMA lakehouse TO tw_other;
GRANT SELECT, UPDATE ON lakehouse.managed_tables TO tw_other;
SET ROLE tw_other;
SELECT lakehouse.set_table_option('tw_free', 'write_mode', 'staged');
SELECT lakehouse.set_table_option('tw_free', 'write_mode', NULL);
SELECT lakehouse.check_table_write_mode('tw_free', 'staged');
RESET ROLE;
SELECT write_mode FROM lakehouse.managed_tables WHERE relid = 'tw_free'::regclass;
REVOKE ALL ON lakehouse.managed_tables FROM tw_other;
REVOKE USAGE ON SCHEMA lakehouse FROM tw_other;
DROP ROLE tw_other;

-- a table under capture is written staged whatever is set: a value is
-- refused, and the row of an enrolled table cannot change at all
INSERT INTO lakehouse.managed_capture_state (relid) VALUES ('tw_free'::regclass);
SELECT lakehouse.set_table_option('tw_free', 'write_mode', 'staged');
SELECT lakehouse.set_table_option('tw_free', 'write_mode', NULL);
DELETE FROM lakehouse.managed_capture_state WHERE relid = 'tw_free'::regclass;

-- a stored value that is neither, which only a write past the function
-- leaves, is refused where the table is read or written
UPDATE lakehouse.managed_tables SET write_mode = 'both' WHERE relid = 'tw_free'::regclass;
SELECT count(id) FROM tw_free;
INSERT INTO tw_free VALUES (1);
SELECT lakehouse.set_table_option('tw_free', 'write_mode', NULL);

DROP TABLE tw_free;
DROP TABLE tw_own;
DROP TABLE tw;
DROP TABLE ts;
DROP USER MAPPING FOR CURRENT_USER SERVER ts_srv;
DROP SERVER ts_srv;
