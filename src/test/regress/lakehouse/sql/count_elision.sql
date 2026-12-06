-- COUNT correctness contract (spec 16, "COUNT must be computed at
-- execution"). The former plan-time elisions — the managed planner-hook
-- rewrite (former count_elision.c) and the FDW upper Const path — are
-- GATED OFF: a plan-time Const served a stale count under prepared-plan
-- reuse, and the managed rewrite stripped the rtable so relation
-- permission checks never ran. These tests pin the behavior any successor
-- execution-time path must preserve.
-- This test runs OFFLINE on purpose: the ledger lives in Postgres, so a
-- staged-serve scan works against the dead endpoint below.
CREATE EXTENSION IF NOT EXISTS lakehouse;
ALTER EXTENSION lakehouse UPDATE; -- managed_count (v1.3)
SELECT lakehouse.version();

SET lakehouse.write_mode = 'staged';
CREATE TABLE cnt_elide (id bigint, name text) USING lakehouse;
DO $$ BEGIN CREATE FOREIGN DATA WRAPPER ce_wrapper
    HANDLER lakehouse.lakehouse_fdw_handler;
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN CREATE SERVER ce_srv FOREIGN DATA WRAPPER ce_wrapper
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh',
             s3_endpoint 'http://s3:9000');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
CREATE USER MAPPING IF NOT EXISTS FOR CURRENT_USER SERVER ce_srv;
SELECT lakehouse.attach_table('cnt_elide'::regclass, 'analytics.cnt_elide', 'ce_srv');

INSERT INTO cnt_elide SELECT g, 'e-'||g FROM generate_series(1, 5) g;

-- execution-time successor (spec 16): the plan is a bare Result whose
-- target is the volatile lakehouse.managed_count(relid) call — the ONLY
-- plan input is the relation descriptor; NO count literal may appear
DO $plan$
DECLARE
    plan json;
BEGIN
    EXECUTE 'EXPLAIN (VERBOSE, FORMAT JSON) SELECT count(*) FROM cnt_elide' INTO plan;
    IF plan #>> '{0,Plan,Node Type}' IS DISTINCT FROM 'Result'
       OR plan #>> '{0,Plan,Output,0}' IS DISTINCT FROM
          format('lakehouse.managed_count(%L::oid)', 'cnt_elide'::regclass::oid) THEN
        RAISE EXCEPTION 'unexpected managed COUNT plan: %', plan;
    END IF;
END $plan$;
SELECT count(*) AS exact FROM cnt_elide;

-- prepared plans stay FRESH across commits (spec 16 blocker 1: a generic
-- prepared COUNT returned 2 before and after a committed third row)
SET plan_cache_mode = force_generic_plan;
PREPARE cnt_p AS SELECT count(*) FROM cnt_elide;
EXECUTE cnt_p;
INSERT INTO cnt_elide VALUES (100, 'x');
EXECUTE cnt_p;
INSERT INTO cnt_elide VALUES (200, 'y');
EXECUTE cnt_p;
-- Compare the ordinary scan with the reused COUNT while rows are still
-- backend-local, then check both subtransaction and transaction rollback.
BEGIN;
INSERT INTO cnt_elide VALUES (300, 'a');
SAVEPOINT s1;
INSERT INTO cnt_elide VALUES (400, 'b');
SELECT array_agg(id ORDER BY id) FROM cnt_elide;
EXECUTE cnt_p;
ROLLBACK TO s1;
EXECUTE cnt_p;
ROLLBACK;
EXECUTE cnt_p;

BEGIN;
INSERT INTO cnt_elide VALUES (300, 'a');
EXECUTE cnt_p;
COMMIT;
EXECUTE cnt_p;
DEALLOCATE cnt_p;
RESET plan_cache_mode;

-- permission semantics: a role without SELECT on the table must NOT be
-- able to read its count (the gated-off hook answered from the ledger
-- without any relation permission check)
CREATE ROLE cnt_deny;
SET ROLE cnt_deny;
SELECT count(*) FROM cnt_elide;
RESET ROLE;

-- negative control: a WHERE clause forces the normal scan path
-- (dead endpoint -> loud failure; no metadata shortcut may answer it)
SELECT count(*) AS filtered FROM cnt_elide WHERE id = 1;

-- The ledger is the whole table only where a scan reads nothing else: the
-- staged write mode, no time-travel pin, nothing published, no NULL row
-- count. Everywhere else count(*) takes the scan path and answers what the
-- scan answers. These create no catalog object: another file of this group
-- prints a relation OID.
--
-- A cow table keeps every row in the remote table, so here it fails like
-- the ordinary aggregate against the dead endpoint (08000): the ledger's
-- rows must not answer. The write mode resolves as the scan resolves it:
-- the reloption first, else the session GUC.
ALTER TABLE cnt_elide SET (write_mode = 'cow');
DO $$
DECLARE
    count_state text;
    scan_state text;
BEGIN
    BEGIN
        PERFORM count(*) FROM cnt_elide;
        RAISE EXCEPTION 'count(*) on a cow table answered from the ledger';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS count_state = RETURNED_SQLSTATE;
    END;
    BEGIN
        PERFORM sum(id) FROM cnt_elide;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'cow_reloption_count=% cow_reloption_scan=%', count_state, scan_state;
END $$;
ALTER TABLE cnt_elide RESET (write_mode);

RESET lakehouse.write_mode;
DO $$
DECLARE
    count_state text;
    scan_state text;
BEGIN
    BEGIN
        PERFORM count(*) FROM cnt_elide;
        RAISE EXCEPTION 'count(*) under the cow GUC answered from the ledger';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS count_state = RETURNED_SQLSTATE;
    END;
    BEGIN
        PERFORM sum(id) FROM cnt_elide;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'cow_guc_count=% cow_guc_scan=%', count_state, scan_state;
END $$;
SET lakehouse.write_mode = 'staged';

-- A time-travel pin (lakehouse.managed_tables.snapshot_id) makes a scan
-- serve exactly that snapshot and no delta: the ledger is not the table.
-- Pinned, count(*) fails like the scan; unpinned, the ledger count is back.
UPDATE lakehouse.managed_tables SET snapshot_id = '1' WHERE relid = 'cnt_elide'::regclass;
DO $$
DECLARE
    count_state text;
    scan_state text;
BEGIN
    BEGIN
        PERFORM count(*) FROM cnt_elide;
        RAISE EXCEPTION 'count(*) on a pinned table answered from the ledger';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS count_state = RETURNED_SQLSTATE;
    END;
    BEGIN
        PERFORM count(id) FROM cnt_elide;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'pinned_count=% pinned_scan=%', count_state, scan_state;
END $$;
UPDATE lakehouse.managed_tables SET snapshot_id = NULL WHERE relid = 'cnt_elide'::regclass;
SELECT count(*) AS unpinned FROM cnt_elide;

-- A published base is read from the remote table, with the delta on top of
-- it: the ledger alone is not the table here either. (A published segment is
-- staged by hand: the scan reads only its snapshot id.)
INSERT INTO lakehouse.lakehouse_delta_segments
    (relid, payload, row_count, published, published_snapshot_id)
VALUES ('cnt_elide'::regclass, '\x00'::bytea, 5, true, 1);
DO $$
DECLARE
    count_state text;
    scan_state text;
BEGIN
    BEGIN
        PERFORM count(*) FROM cnt_elide;
        RAISE EXCEPTION 'count(*) on a published base answered from the ledger';
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS count_state = RETURNED_SQLSTATE;
    END;
    BEGIN
        PERFORM count(id) FROM cnt_elide;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS scan_state = RETURNED_SQLSTATE;
    END;
    RAISE NOTICE 'published_count=% published_scan=%', count_state, scan_state;
END $$;
DELETE FROM lakehouse.lakehouse_delta_segments
WHERE relid = 'cnt_elide'::regclass AND published;
SELECT count(*) AS unpublished_again FROM cnt_elide;
