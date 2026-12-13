-- Owner inventory is an explicit grant. The staged base is empty even
-- when the attached catalog cannot be reached and a local overlay exists.
CREATE EXTENSION lakehouse VERSION '1.43';
ALTER EXTENSION lakehouse UPDATE;
CREATE ROLE inventory_owner;
CREATE ROLE inventory_reader;
GRANT USAGE ON SCHEMA lakehouse TO inventory_owner, inventory_reader;
CREATE SERVER inventory_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'inventory');
CREATE USER MAPPING FOR inventory_owner SERVER inventory_srv;
GRANT USAGE ON FOREIGN SERVER inventory_srv TO inventory_owner;
CREATE TABLE inventory_staged (id bigint) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('inventory_staged', 'demo.t', 'inventory_srv');
CREATE USER MAPPING FOR CURRENT_USER SERVER inventory_srv;
INSERT INTO inventory_staged VALUES (1);
DROP USER MAPPING FOR CURRENT_USER SERVER inventory_srv;
ALTER TABLE inventory_staged OWNER TO inventory_owner;
GRANT SELECT ON inventory_staged TO inventory_reader;
SET ROLE inventory_owner;
SELECT count(*) FROM lakehouse.data_files('inventory_staged');
SELECT * FROM lakehouse.table_health('inventory_staged');
RESET ROLE;
GRANT EXECUTE ON FUNCTION lakehouse.data_files(regclass,bigint),
    lakehouse.table_health(regclass,bigint) TO inventory_owner, inventory_reader;
SET ROLE inventory_reader;
SELECT count(*) FROM lakehouse.data_files('inventory_staged');
RESET ROLE;
SET ROLE inventory_owner;
SELECT count(*) FROM lakehouse.data_files('inventory_staged');
SELECT snapshot_id_resolved IS NULL AS no_base, file_count, total_bytes,
       small_files, small_file_ratio IS NULL AS empty
  FROM lakehouse.table_health('inventory_staged');
SELECT count(*) FROM lakehouse.data_files('inventory_staged', 42);
REVOKE SELECT ON inventory_staged FROM inventory_owner;
SELECT * FROM lakehouse.table_health('inventory_staged');
RESET ROLE;
DROP TABLE inventory_staged;
DROP USER MAPPING FOR inventory_owner SERVER inventory_srv;
DROP SERVER inventory_srv;
DROP EXTENSION lakehouse;
DROP ROLE inventory_reader, inventory_owner;
