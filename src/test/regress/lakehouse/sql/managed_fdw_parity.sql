-- Spec 22: Managed Cut (TableAM) vs FDW parity regression tests
-- Covers:
--   Slice 1: Managed TableAM ANALYZE & relation_estimate_size parity
--   Slice 2: FDW IMPORT FOREIGN SCHEMA wiring
--   Slice 3: Managed TableAM COPY FROM (multi_insert) & TRUNCATE
--   Slice 4: Managed TableAM CustomScan projection & predicate pruning pushdown

CREATE EXTENSION IF NOT EXISTS lakehouse;

-- ============================================================
-- Slice 1 & 3: Staged managed table + COPY FROM + ANALYZE
-- ============================================================
CREATE TABLE parity_staged (
    id int,
    grp text,
    val bigint
) USING lakehouse WITH (
    table = 'ns.parity_staged',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);

-- Unanalyzed managed table reports non-zero conservative estimate (zero I/O)
SELECT relpages, reltuples FROM pg_class WHERE relname = 'parity_staged';

-- Slice 3: COPY FROM via lakehouse_multi_insert
COPY parity_staged (id, grp, val) FROM STDIN;
1	a	10
2	a	20
3	b	30
4	b	40
5	c	50
6	c	60
7	d	70
8	d	80
9	e	90
10	e	100
\.

SELECT count(*), sum(val) FROM parity_staged;

-- Slice 1: ANALYZE populates pg_class.reltuples/relpages and pg_stats
ANALYZE parity_staged;

SELECT relpages > 0 AS has_pages, reltuples = 10 AS exact_tuples
FROM pg_class
WHERE relname = 'parity_staged';

SELECT attname, n_distinct
FROM pg_stats
WHERE tablename = 'parity_staged'
ORDER BY attname;

-- Slice 3 (follow-up): TRUNCATE is transactional.  A staged table's
-- unpublished rows live in the local delta ledger; TRUNCATE deletes them
-- with a plain MVCC DELETE inside the transaction (ROLLBACK / ROLLBACK TO
-- SAVEPOINT restore them, the publisher never sees them), and rows already
-- published into the catalog base are overwritten at PRE_COMMIT.
CREATE TABLE parity_trunc (id int) USING lakehouse WITH (
    table = 'ns.parity_trunc',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
INSERT INTO parity_trunc VALUES (1), (2), (3);
SELECT count(*) AS before_trunc FROM parity_trunc;
BEGIN;
TRUNCATE parity_trunc;
ROLLBACK;
SELECT count(*) AS after_rollback FROM parity_trunc;
TRUNCATE parity_trunc;
SELECT count(*) AS after_truncate FROM parity_trunc;
INSERT INTO parity_trunc VALUES (10), (11);
SELECT count(*) AS after_reinsert FROM parity_trunc;
SELECT string_agg(id::text, ',' ORDER BY id) AS rows_after_reinsert FROM parity_trunc;

-- Same-transaction truncate + write is refused (55000) in BOTH orders: a
-- truncate supersedes this transaction's own staged rows, never merges.
BEGIN;
TRUNCATE parity_trunc;
INSERT INTO parity_trunc VALUES (99);
ROLLBACK;
SELECT count(*) AS after_trunc_then_insert FROM parity_trunc;
BEGIN;
INSERT INTO parity_trunc VALUES (98);
TRUNCATE parity_trunc;
ROLLBACK;
SELECT count(*) AS after_insert_then_trunc FROM parity_trunc;

-- ROLLBACK TO SAVEPOINT undoes the truncate with the savepoint (heap
-- semantics): the ledger rows come back, no truncate is committed.
BEGIN;
SAVEPOINT s;
TRUNCATE parity_trunc;
ROLLBACK TO s;
COMMIT;
SELECT count(*) AS after_savepoint_undo FROM parity_trunc;

-- The truncate is visible to this transaction's own reads (heap semantics).
BEGIN;
TRUNCATE parity_trunc;
SELECT count(*) AS same_txn_after_truncate FROM parity_trunc;
ROLLBACK;
SELECT count(*) AS after_read_rollback FROM parity_trunc;

-- A repeated TRUNCATE in one transaction is allowed (heap semantics),
-- within one subtransaction and across a savepoint boundary.
BEGIN;
TRUNCATE parity_trunc;
TRUNCATE parity_trunc;
COMMIT;
SELECT count(*) AS after_repeated_truncate FROM parity_trunc;
INSERT INTO parity_trunc VALUES (5), (6);
BEGIN;
TRUNCATE parity_trunc;
SAVEPOINT s3;
TRUNCATE parity_trunc;
COMMIT;
SELECT count(*) AS after_repeat_across_savepoint FROM parity_trunc;

-- A table created earlier in the SAME transaction and truncated inside a
-- NESTED subtransaction (savepoint; the plpgsql EXCEPTION-block shape)
-- takes the same-transaction semantics: the truncate is visible at once.
BEGIN;
CREATE TABLE parity_nested (id int) USING lakehouse WITH (
    table = 'ns.parity_nested',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
INSERT INTO parity_nested VALUES (1), (2);
SAVEPOINT sn;
TRUNCATE parity_nested;
SELECT count(*) AS nested_same_txn_after_truncate FROM parity_nested;
ROLLBACK TO sn;
SELECT count(*) AS nested_after_rollback_to FROM parity_nested;
SAVEPOINT sn2;
TRUNCATE parity_nested;
RELEASE SAVEPOINT sn2;
SELECT count(*) AS nested_after_release FROM parity_nested;
ROLLBACK;

-- The intent is armed only AFTER every fallible step: when the base read
-- fails inside a savepoint, ROLLBACK TO must leave the table exactly as it
-- was (nothing armed, nothing committed), as heap does.
BEGIN;
CREATE TABLE parity_armed (id int) USING lakehouse WITH (
    table = 'ns.parity_armed',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
INSERT INTO parity_armed VALUES (1), (2);
SAVEPOINT sa;
-- make the base read fail: the ledger column it names is gone for this txn
ALTER TABLE lakehouse.lakehouse_delta_segments RENAME COLUMN published_snapshot_id TO published_snapshot_id_x;
\set VERBOSITY terse
TRUNCATE parity_armed;
\unset VERBOSITY
ROLLBACK TO sa;
SELECT count(*) AS armed_after_failed_base_read FROM parity_armed;
COMMIT;
SELECT count(*) AS armed_after_commit FROM parity_armed;
DROP TABLE parity_armed;

-- A refused enrollment must not leave a half-built write entry behind: for a
-- table without identity, TRUNCATE and INSERT fail inside a savepoint, and
-- after ROLLBACK TO both must fail again with the SAME error — never
-- "succeed" on the retry and then fail the COMMIT with a catalog error.
CREATE TABLE parity_noid (id int) USING lakehouse WITH (write_mode = 'staged');
BEGIN;
SAVEPOINT sn;
\set VERBOSITY terse
TRUNCATE parity_noid;
ROLLBACK TO sn;
INSERT INTO parity_noid VALUES (1);
ROLLBACK TO sn;
TRUNCATE parity_noid;
\unset VERBOSITY
ROLLBACK;
DROP TABLE parity_noid;

-- A FAILED multi-table TRUNCATE must leave the other table's rows alone, as
-- heap does.  parity_mt_b is an EARLIER-transaction table with a pending
-- INSERT in this transaction -> 55000 -> the whole statement fails after
-- parity_mt_a's callback ran; parity_mt_a's own rows must survive.
CREATE TABLE parity_mt_b (id int) USING lakehouse WITH (
    table = 'ns.parity_mt_b',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
BEGIN;
CREATE TABLE parity_mt_a (id int) USING lakehouse WITH (
    table = 'ns.parity_mt_a',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
INSERT INTO parity_mt_a VALUES (1), (2);
INSERT INTO parity_mt_b VALUES (9);
SAVEPOINT sm;
TRUNCATE parity_mt_a, parity_mt_b;
ROLLBACK TO sm;
SELECT count(*) AS mt_a_after_failed_truncate FROM parity_mt_a;
ROLLBACK;
DROP TABLE parity_mt_b;

-- A never-published staged table: TRUNCATE then INSERT in the same
-- transaction is still refused (both orders, both modes — nothing to
-- overwrite does not weaken the guard).
BEGIN;
TRUNCATE parity_trunc;
INSERT INTO parity_trunc VALUES (97);
ROLLBACK;

-- A prune of tombstones by ROLLBACK TO SAVEPOINT leaves no pending work:
-- TRUNCATE is not refused for a write session merely left open.
INSERT INTO parity_trunc VALUES (1), (2);
BEGIN;
SAVEPOINT s2;
SELECT count(*) AS before_prune FROM parity_trunc WHERE id = 1;
ROLLBACK TO s2;
TRUNCATE parity_trunc;
COMMIT;
SELECT count(*) AS after_prune_then_truncate FROM parity_trunc;

-- ON COMMIT DELETE ROWS truncates a table created in the SAME transaction:
-- that runs after PRE_COMMIT captured this transaction's staged rows, with
-- no snapshot to hide them under.  Refused loudly (0A000) rather than
-- reporting success while the rows survive.
CREATE TEMP TABLE parity_oncommit (id int) USING lakehouse WITH (
    table = 'ns.parity_oncommit',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
) ON COMMIT DELETE ROWS;


-- COPY FROM in cow mode: lakehouse_multi_insert stages through the same
-- write session as single-row INSERT, which opens on the first row.  With
-- the unreachable catalog the failure is the ordinary open error (08000),
-- proving COPY takes the write path rather than 0A000.
BEGIN;
CREATE TABLE parity_cow (id int, val text) USING lakehouse WITH (
    table = 'ns.parity_cow',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'cow'
);
COPY parity_cow (id, val) FROM STDIN;
1	a
2	b
\.
ROLLBACK;

-- Projection over the base Parquet path is exercised by the fixture suites
-- (fdw/scan_files); here the staged overlay is the data source.  NOTE:
-- ALTER TABLE ... DROP/ADD COLUMN after delta segments exist is a known
-- pre-existing staged-delta limitation (positional JSON payloads re-parsed
-- against the current tupdesc) and is out of scope for spec 22.

-- ============================================================
-- Slice 4: Managed TableAM CustomScan projection & pruning.
-- Pushdown is only offered for cow-mode tables (a staged table opens no
-- scan session, so a pushed predicate could never be applied); with no
-- reachable catalog the EXPLAIN-only plan still shows the pushdown, and
-- the staged tables above keep plain Seq Scan for that reason.
CREATE TABLE parity_cow (id int, grp text, val bigint) USING lakehouse WITH (
    table = 'ns.parity_cow',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'cow'
);

-- Unanalyzed: planner sees a non-zero fallback (1-page floor / 1000 rows)
-- rather than 0/0 for a table that has never been ANALYZE-d.
EXPLAIN (COSTS ON, TIMING OFF, ANALYZE OFF)
SELECT * FROM parity_cow WHERE id = 1;

EXPLAIN (COSTS OFF)
SELECT id FROM parity_cow WHERE id > 5;

-- Staged tables: no session, so no CustomScan (no false pushdown line).
EXPLAIN (COSTS OFF)
SELECT id FROM parity_staged WHERE id > 5;

-- System-column references keep plain Seq Scan: the managed synthetic ctid
-- is the row identity for positioned UPDATE/DELETE and a CustomScan's scan
-- slot is virtual (slot_getsysattr errors), so the hook must decline.
EXPLAIN (COSTS OFF)
SELECT ctid::text FROM parity_cow WHERE id > 5;

-- TABLESAMPLE and row marks keep their core plans.
EXPLAIN (COSTS OFF)
SELECT id FROM parity_cow TABLESAMPLE SYSTEM (10) WHERE id > 5;
EXPLAIN (COSTS OFF)
SELECT id FROM parity_cow WHERE id > 5 FOR UPDATE;

-- Full-width scan without quals keeps plain Seq Scan.
EXPLAIN (COSTS OFF)
SELECT id, grp, val FROM parity_cow;

-- ============================================================
-- Shared read model (read_planning.h): a read of a managed table is priced
-- exactly as a read of a foreign table, 10 * pages + 10 * rows *
-- cpu_operator_cost, by the one function both faces call.  That holds for
-- the CustomScan and for the plain TableAM Seq Scan the managed face keeps
-- (both read the same snapshot through the same reader); core's heap terms
-- (seq_page_cost, cpu_tuple_cost) do not enter it.  With equal costs the
-- narrowing CustomScan still replaces the plain scan (the Slice 4 plans
-- above), because the managed face retires the scan it dominates.  A
-- foreign table's read goes through the same function: with no reachable
-- catalog it plans on core's default size, and is priced the same way.
-- ============================================================
CREATE SERVER parity_read_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER parity_read_srv
    OPTIONS (token 't');
CREATE FOREIGN TABLE parity_ft (id int, grp text, val bigint)
    SERVER parity_read_srv OPTIONS (table 'ns.parity_ft');

CREATE FUNCTION parity_read_cost(q text, OUT node text, OUT plan_rows numeric,
                                 OUT total numeric)
LANGUAGE plpgsql AS $$
DECLARE
    plan json;
BEGIN
    EXECUTE 'EXPLAIN (FORMAT JSON) ' || q INTO plan;
    node := plan->0->'Plan'->>'Node Type';
    plan_rows := (plan->0->'Plan'->>'Plan Rows')::numeric;
    total := (plan->0->'Plan'->>'Total Cost')::numeric;
END $$;

CREATE TEMP TABLE parity_reads (label text, q text);
INSERT INTO parity_reads VALUES
    ('custom scan',  'SELECT * FROM parity_cow WHERE id = 1'),
    ('foreign scan', 'SELECT id FROM parity_ft'),
    ('plain scan',   'SELECT id FROM parity_staged WHERE id > 5');

-- The model at the defaults.
CREATE TEMP TABLE parity_at_default AS
SELECT r.label, c.node, c.plan_rows, c.total
FROM parity_reads r, parity_read_cost(r.q) c;
SELECT * FROM parity_at_default ORDER BY label;

-- Its per-row term: raising cpu_operator_cost by 0.0975 (0.0025 -> 0.1)
-- moves each total by exactly 10 * rows * 0.0975 (EXPLAIN rounds costs to
-- two decimals, so the model's figure is rounded the same way).
SET cpu_operator_cost = 0.1;
SELECT d.label, c.total - d.total AS moved,
       c.total - d.total = round(10 * d.plan_rows * 0.0975, 2) AS as_modelled
FROM parity_at_default d
JOIN parity_reads r USING (label), parity_read_cost(r.q) c
ORDER BY d.label;
RESET cpu_operator_cost;

-- Core's heap terms are not part of it: the totals do not move.
SET seq_page_cost = 7;
SET cpu_tuple_cost = 0.5;
SELECT r.label, c.node, c.total
FROM parity_reads r, parity_read_cost(r.q) c ORDER BY r.label;
RESET seq_page_cost;
RESET cpu_tuple_cost;

-- Only reads of the snapshot are the model's: a TID point read keeps core's
-- estimate, so core's own terms move it.
CREATE TEMP TABLE parity_tid AS
SELECT * FROM parity_read_cost('SELECT id FROM parity_cow WHERE ctid = ''(0,1)''');
SELECT node, total FROM parity_tid;
SET cpu_tuple_cost = 0.5;
SELECT c.node, c.total > t.total AS core_terms_move_it
FROM parity_tid t, parity_read_cost('SELECT id FROM parity_cow WHERE ctid = ''(0,1)''') c;
RESET cpu_tuple_cost;
DROP TABLE parity_tid;

DROP TABLE parity_at_default;
DROP TABLE parity_reads;
DROP FUNCTION parity_read_cost(text);
DROP FOREIGN TABLE parity_ft;
DROP USER MAPPING FOR CURRENT_USER SERVER parity_read_srv;
DROP SERVER parity_read_srv;


-- Slice 2: FDW IMPORT FOREIGN SCHEMA wiring (not 0A000)
-- ============================================================
CREATE SERVER parity_srv FOREIGN DATA WRAPPER lakehouse_fdw
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh');
CREATE USER MAPPING FOR CURRENT_USER SERVER parity_srv
    OPTIONS (token 't');

DO $$
DECLARE
    state text;
BEGIN
    IMPORT FOREIGN SCHEMA ns LIMIT TO (tbl1) FROM SERVER parity_srv INTO public;
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE;
    -- Must reach connection/catalog layer (08000/HV00N), NOT 0A000 (unsupported)
    RAISE NOTICE 'import_sqlstate=%', state;
END $$;

DROP USER MAPPING FOR CURRENT_USER SERVER parity_srv;
DROP SERVER parity_srv;
DROP TABLE parity_staged;
DROP TABLE parity_cow;
