-- adopt_base (module 03, "adopt the published base"): a staged table adopts
-- the remote table's head as its published base, so one attached to an
-- existing remote table -- or re-attached after a logical restore -- reads
-- its published rows without a publish of its own.  The refusals are
-- pinned with their SQLSTATE, message, DETAIL and HINT; the live cases are
-- the CI fixture's (managed-dump-restore-check.py), and the capture-bound
-- refusal the capture-binding fixture's.
CREATE EXTENSION IF NOT EXISTS lakehouse;

CREATE SERVER adopt_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER adopt_srv OPTIONS (token 'owner-token');

-- One refusal, four lines: SQLSTATE, message, DETAIL, HINT (when there is
-- one); "no error" when the call went through.
CREATE FUNCTION pg_temp.adopt_refusal(t regclass) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
    s text; m text; d text; h text;
BEGIN
    PERFORM lakehouse.adopt_base(t);
    RETURN NEXT 'no error';
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS s = RETURNED_SQLSTATE, m = MESSAGE_TEXT,
                            d = PG_EXCEPTION_DETAIL, h = PG_EXCEPTION_HINT;
    RETURN NEXT 'state ' || s;
    RETURN NEXT 'message ' || m;
    IF d IS NOT NULL THEN RETURN NEXT 'detail ' || d; END IF;
    IF h IS NOT NULL THEN RETURN NEXT 'hint ' || h; END IF;
END $$;

-- No table named.
SELECT lakehouse.adopt_base(NULL);
SELECT pg_temp.adopt_refusal(NULL);

-- Not a managed table.
CREATE TABLE adopt_heap (id int);
SELECT pg_temp.adopt_refusal('adopt_heap');

-- A managed table without an identity: the feature error, its DETAIL and
-- HINT naming what to run.
CREATE TABLE adopt_free (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT pg_temp.adopt_refusal('adopt_free');

-- A table with capture state reads through its enrollment: nothing to
-- adopt (a real enrollment's refusal is the capture-binding fixture's).
CREATE TABLE adopt_bound (id int) USING lakehouse WITH (write_mode = 'staged');
INSERT INTO lakehouse.managed_capture_state (relid) VALUES ('adopt_bound'::regclass);
SELECT pg_temp.adopt_refusal('adopt_bound');

-- Only a staged read consults the ledger's base: a table pinned to another
-- write mode has nothing to adopt.
CREATE TABLE adopt_cow (id int) USING lakehouse WITH (write_mode = 'cow');
SELECT lakehouse.attach_table('adopt_cow', 'ns.adopt_cow', 'adopt_srv');
SELECT pg_temp.adopt_refusal('adopt_cow');

-- Attached, nothing staged, no pin: the catalog answers -- here through the
-- dead endpoint, a connection error naming the remote.
CREATE TABLE adopt_t (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('adopt_t', 'ns.adopt_t', 'adopt_srv');
SELECT pg_temp.adopt_refusal('adopt_t');

-- Unpublished staged rows: refused before any catalog contact -- a publish
-- moves the base itself.
SET lakehouse.write_mode = 'staged';
INSERT INTO adopt_t VALUES (1);
SELECT pg_temp.adopt_refusal('adopt_t');
SELECT count(*) FROM adopt_t;

-- A time-travel pin: the table reads its pin.
CREATE TABLE adopt_pin (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('adopt_pin', 'ns.adopt_pin', 'adopt_srv');
UPDATE lakehouse.managed_tables SET snapshot_id = '42'
 WHERE relid = 'adopt_pin'::regclass;
SELECT pg_temp.adopt_refusal('adopt_pin');

-- Not the table's owner: the function resolves for any role (EXECUTE is
-- PUBLIC) and refuses inside, for the owner only.
CREATE ROLE adopt_other;
GRANT USAGE ON SCHEMA lakehouse TO adopt_other;
GRANT SELECT ON adopt_t TO adopt_other;
SET ROLE adopt_other;
SELECT pg_temp.adopt_refusal('adopt_t');
RESET ROLE;

-- Nothing was recorded: no base marker for any of them.
SELECT relid::regclass, count(*) FROM lakehouse.lakehouse_delta_segments
 WHERE published GROUP BY 1;

-- The base a staged read pins is the relation's pointer,
-- managed_tables.base_snapshot_id (extension 1.38): the newest published
-- snapshot, as the publisher, adopt_base and a truncate record it.  No
-- rule over the published segments holds -- segment ids are minted at
-- staging and need not commit in order, snapshot ids are not ordered
-- across engines (this stack mints them from the clock, other engines at
-- random) -- so a larger snapshot id on another segment does not win.
-- The scan names the snapshot it pins.
CREATE TABLE adopt_pointer (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('adopt_pointer', 'ns.adopt_pointer', 'adopt_srv');
INSERT INTO lakehouse.lakehouse_delta_segments
    (seg_id, relid, payload, row_count, published, published_snapshot_id)
    OVERRIDING SYSTEM VALUE VALUES
    (990001, 'adopt_pointer'::regclass, convert_to('[[8]]', 'UTF8'), 1, true, 900),
    (990002, 'adopt_pointer'::regclass, convert_to('[[9]]', 'UTF8'), 1, true, 100);
UPDATE lakehouse.managed_tables SET base_snapshot_id = 100
 WHERE relid = 'adopt_pointer'::regclass;
SELECT id FROM adopt_pointer;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = 'adopt_pointer'::regclass;

-- A relation without a pointer (published before 1.38 and not since, or a
-- ledger written by hand) falls back to the pre-1.38 rule: the
-- numerically largest published snapshot id.
CREATE TABLE adopt_no_pointer (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('adopt_no_pointer', 'ns.adopt_no_pointer', 'adopt_srv');
INSERT INTO lakehouse.lakehouse_delta_segments
    (seg_id, relid, payload, row_count, published, published_snapshot_id)
    OVERRIDING SYSTEM VALUE VALUES
    (990011, 'adopt_no_pointer'::regclass, convert_to('[[8]]', 'UTF8'), 1, true, 900),
    (990012, 'adopt_no_pointer'::regclass, convert_to('[[9]]', 'UTF8'), 1, true, 100);
SELECT id FROM adopt_no_pointer;
-- The truncate path reads the same base (lakehouse_published_base): with no
-- pointer it too consults the ledger.  The ledger column renamed away, as
-- managed_fdw_parity does, makes that read fail at the statement (without
-- the fallback the truncate would have seen no base and gone on to the
-- write session instead).
CREATE TABLE adopt_trunc (id int) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('adopt_trunc', 'ns.adopt_trunc', 'adopt_srv');
INSERT INTO lakehouse.lakehouse_delta_segments
    (seg_id, relid, payload, row_count, published, published_snapshot_id)
    OVERRIDING SYSTEM VALUE VALUES
    (990021, 'adopt_trunc'::regclass, convert_to('[[8]]', 'UTF8'), 1, true, 900);
ALTER TABLE lakehouse.lakehouse_delta_segments RENAME COLUMN published_snapshot_id TO published_snapshot_id_x;
\set VERBOSITY terse
TRUNCATE adopt_trunc;
\unset VERBOSITY
ALTER TABLE lakehouse.lakehouse_delta_segments RENAME COLUMN published_snapshot_id_x TO published_snapshot_id;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = 'adopt_no_pointer'::regclass;

RESET lakehouse.write_mode;
DELETE FROM lakehouse.managed_capture_state WHERE relid = 'adopt_bound'::regclass;
DROP TABLE adopt_heap, adopt_free, adopt_bound, adopt_cow, adopt_t, adopt_pin, adopt_pointer, adopt_no_pointer, adopt_trunc;
DROP USER MAPPING FOR CURRENT_USER SERVER adopt_srv;
DROP SERVER adopt_srv;
DROP OWNED BY adopt_other;
DROP ROLE adopt_other;
