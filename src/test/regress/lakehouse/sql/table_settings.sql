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
SELECT lakehouse.set_table_option('ts', 'write_mode', 'cow');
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

DROP TABLE ts;
DROP USER MAPPING FOR CURRENT_USER SERVER ts_srv;
DROP SERVER ts_srv;
