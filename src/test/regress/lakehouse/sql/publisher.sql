CREATE EXTENSION IF NOT EXISTS lakehouse;
SELECT lakehouse.version();
-- P4c (spec 15 §4): the publisher background worker runs (preloaded)
-- and appears as a distinct backend type. Offline acceptance: the
-- worker EXISTS and the loop survives (the live emission behavior was
-- proven by publish_staged in P4 slice 1/2).
SELECT lakehouse.start_publisher() AS registered;
SELECT pg_sleep(2);
SELECT count(*) >= 1 AS publisher_running
    FROM pg_stat_activity
    WHERE backend_type = 'lakehouse publisher';

-- lakehouse.start_publisher() is an operator action: it registers the worker
-- that publishes every staged table with stored credentials, so it is not
-- granted to PUBLIC (0.2). A standby needs none and gets false there;
-- publisher-standby-check.sh pins that path, which a regress run cannot.
SELECT has_function_privilege('public', 'lakehouse.start_publisher()', 'EXECUTE') AS public_exec;
CREATE ROLE publisher_outsider;
GRANT USAGE ON SCHEMA lakehouse TO publisher_outsider;
SET ROLE publisher_outsider;
SELECT lakehouse.start_publisher();
RESET ROLE;
REVOKE USAGE ON SCHEMA lakehouse FROM publisher_outsider;
DROP ROLE publisher_outsider;

-- the knobs exist and are postmaster-fixed
SHOW lakehouse.publisher_enabled;
SHOW lakehouse.publish_database;
SET lakehouse.publisher_enabled = false;

-- Publisher scope (spec 15 §4.1, extension 1.30): the worker drains ONLY the
-- tables that opted in with WITH (auto_publish = on); nothing is handed to it
-- by default (the ds3 pilot flushed dump-restored fixture tables on its first
-- cycle). table_auto_publish() IS the discovery predicate, so these pin the
-- scope without waiting on a publish cycle. Manual publish_staged never asks.
CREATE TABLE pub_scope_in (id bigint) USING lakehouse WITH (auto_publish = 'on');
CREATE TABLE pub_scope_out (id bigint) USING lakehouse;
SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass) AS opted_in,
       lakehouse.table_auto_publish('pub_scope_out'::regclass) AS default_out,
       lakehouse.table_auto_publish(NULL::regclass) AS null_target;
-- a non-lakehouse relation is out of scope even though it has reloptions
CREATE TEMP TABLE pub_scope_heap (id bigint) WITH (fillfactor = 80);
SELECT lakehouse.table_auto_publish('pub_scope_heap'::regclass) AS heap_out_of_scope;
-- the value is validated at SET time, not on first decode
CREATE TABLE pub_scope_bad (id bigint) USING lakehouse WITH (auto_publish = 'yes');
ALTER TABLE pub_scope_in SET (auto_publish = 'maybe');
-- spelling variants decode to the same flag
ALTER TABLE pub_scope_in SET (auto_publish = 'off');
SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass) AS off_word;
ALTER TABLE pub_scope_in SET (auto_publish = 'false');
SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass) AS false_word;
ALTER TABLE pub_scope_in SET (auto_publish = '1');
SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass) AS one;
ALTER TABLE pub_scope_in RESET (auto_publish);
SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass) AS reset_unsets;
-- the option is a lakehouse key: a heap table's reloptions reject it
CREATE TABLE pub_scope_heap2 (id bigint) WITH (auto_publish = 'on');
DROP TABLE pub_scope_in, pub_scope_out;

-- Legacy segments beside bound capture (spec 15 §4.3.2, extension 1.33): the
-- worker's discovery never selects a capture-bound relation -- its legacy
-- rows can never publish (publish_staged refuses the relation) -- and an
-- operator tool drops the stranded rows. legacy_publish_pending() IS the
-- discovery predicate for one table, so this pins the exclusion without a
-- worker cycle.
CREATE FOREIGN DATA WRAPPER pub_legacy_wrapper HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER pub_legacy_srv FOREIGN DATA WRAPPER pub_legacy_wrapper
    OPTIONS (endpoint 'http://127.0.0.1:1/catalog', warehouse 'smoke',
             s3_endpoint 'http://127.0.0.1:1');
CREATE USER MAPPING FOR CURRENT_USER SERVER pub_legacy_srv
    OPTIONS (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE TABLE pub_legacy_free (id bigint) USING lakehouse WITH (auto_publish = 'on');
CREATE TABLE pub_legacy_bound (id bigint) USING lakehouse WITH (auto_publish = 'on');
SELECT lakehouse.attach_table('pub_legacy_free'::regclass, 'analytics.pub_legacy_free', 'pub_legacy_srv');
SELECT lakehouse.attach_table('pub_legacy_bound'::regclass, 'analytics.pub_legacy_bound', 'pub_legacy_srv');
SET lakehouse.write_mode = 'staged';
INSERT INTO pub_legacy_free VALUES (1);
INSERT INTO pub_legacy_bound VALUES (1);
SELECT lakehouse.legacy_publish_pending('pub_legacy_free'::regclass) AS free_pending,
       lakehouse.legacy_publish_pending(NULL::regclass) AS null_target;
-- under bound capture (a managed_capture_state row): skipped by discovery,
-- refused by the manual path (a synthetic state row has no active binding,
-- so the refusal names that; a live binding refuses with 0A000)
INSERT INTO lakehouse.managed_capture_state (relid) VALUES ('pub_legacy_bound'::regclass);
SELECT lakehouse.legacy_publish_pending('pub_legacy_bound'::regclass) AS bound_skipped;
-- the status view counts what discovery counts: the free table's segment,
-- not the bound table's
SELECT relation, pending_segments, auto_publish FROM lakehouse.publication_status
    WHERE relation::text LIKE 'pub_legacy_%' ORDER BY 1;
SELECT lakehouse.publish_staged('pub_legacy_bound');
-- the operator tool: only on a bound relation; deletes the stranded rows
SELECT lakehouse.ledger_drop_legacy_segments('pub_legacy_free'::regclass);
SELECT lakehouse.ledger_drop_legacy_segments(NULL::regclass);
SET client_min_messages = warning;
SELECT lakehouse.ledger_drop_legacy_segments('pub_legacy_bound'::regclass) AS dropped;
RESET client_min_messages;
SELECT count(*) = 0 AS none_left FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'pub_legacy_bound'::regclass;
SELECT lakehouse.legacy_publish_pending('pub_legacy_bound'::regclass) AS nothing_pending;
DELETE FROM lakehouse.managed_capture_state WHERE relid = 'pub_legacy_bound'::regclass;
DELETE FROM lakehouse.lakehouse_delta_segments
    WHERE relid IN ('pub_legacy_free'::regclass, 'pub_legacy_bound'::regclass);
DROP TABLE pub_legacy_free, pub_legacy_bound;
-- the mapping goes first so the cascade notice carries no user name
DROP USER MAPPING FOR CURRENT_USER SERVER pub_legacy_srv;
DROP FOREIGN DATA WRAPPER pub_legacy_wrapper CASCADE;
