-- Quickstart only: attach the demo Iceberg table. The keys are the bundled
-- store's demo keys; a real deployment supplies its own through its secret
-- provisioning.
CREATE EXTENSION lakehouse;
CREATE SERVER demo FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://lakekeeper:8181/catalog', warehouse 'demo',
             s3_endpoint 'http://s3:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER demo
    OPTIONS (s3_access_key 'quickstart', s3_secret_key 'quickstart-password');
CREATE FOREIGN TABLE events (id bigint, at timestamptz) SERVER demo
    OPTIONS (table 'demo.events', writable 'true');
