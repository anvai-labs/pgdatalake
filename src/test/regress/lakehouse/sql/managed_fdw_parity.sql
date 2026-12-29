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

-- A parent row survives repeated savepoint aborts. The discarded text
-- must leave the writer context even though the transaction stays open.
BEGIN;
INSERT INTO parity_staged VALUES (11, 'parent', 110);
SAVEPOINT discard_rows;
INSERT INTO parity_staged VALUES (13, 'discard outer', 130);
SAVEPOINT inner_rows;
INSERT INTO parity_staged SELECT i, repeat('x', 32768), NULL FROM generate_series(1, 130) i;
RELEASE SAVEPOINT inner_rows;
INSERT INTO parity_staged VALUES (14, 'discard after release', 140);
ROLLBACK TO discard_rows;
INSERT INTO parity_staged SELECT i, repeat('y', 32768), NULL FROM generate_series(1, 130) i;
ROLLBACK TO discard_rows;
SELECT count(*) = 2 AND sum(used_bytes) < 1048576 AS reclaimed
FROM pg_backend_memory_contexts WHERE name IN ('lakehouse managed write', 'lakehouse staged values');
INSERT INTO parity_staged VALUES (12, NULL, 120);
SELECT count(*) = 12 AND sum(val) = 780 AS intact FROM parity_staged;
ROLLBACK;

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
-- With no reachable catalog the EXPLAIN-only plan still shows the pushdown.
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

-- Staged tables: the published files are narrowed the same way.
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
    ('plain scan',   'SELECT ctid FROM parity_cow WHERE id > 5');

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

-- A condition on ctid filters a scan of the snapshot, so the model prices it
-- too: core builds no TID scan of a managed table, whatever is enabled.
SET enable_seqscan = off;
SELECT q.label, c.node, c.total
FROM (VALUES ('equal', 'ctid = ''(0,1)'''), ('range', 'ctid > ''(0,1)'''),
             ('list', 'ctid = ANY (ARRAY[''(0,1)'']::tid[])')) AS q(label, cond),
     parity_read_cost('SELECT id FROM parity_cow WHERE ' || q.cond) c
ORDER BY q.label;
RESET enable_seqscan;
-- An UPDATE or DELETE does not use the ctid of its target.
DELETE FROM parity_cow WHERE ctid = '(0,1)';
UPDATE parity_cow SET val = 1 WHERE ctid = '(0,1)';
-- Row security is where the statement is planned, whatever the command.
CREATE ROLE regress_parity_reader;
GRANT SELECT, DELETE ON parity_cow TO regress_parity_reader;
GRANT USAGE ON SCHEMA lakehouse TO regress_parity_reader;
ALTER TABLE parity_cow ENABLE ROW LEVEL SECURITY;
CREATE POLICY parity_all ON parity_cow FOR SELECT USING (true);
CREATE POLICY parity_kept ON parity_cow FOR DELETE USING (ctid <> '(0,1)');
SET ROLE regress_parity_reader;
EXPLAIN (COSTS OFF) DELETE FROM parity_cow;
EXPLAIN (COSTS OFF) MERGE INTO parity_cow USING (SELECT 1 AS one) q ON id = q.one WHEN MATCHED THEN DELETE;
RESET ROLE;
DROP POLICY parity_all ON parity_cow;
DROP POLICY parity_kept ON parity_cow;
ALTER TABLE parity_cow DISABLE ROW LEVEL SECURITY;
REVOKE ALL ON parity_cow FROM regress_parity_reader;
REVOKE USAGE ON SCHEMA lakehouse FROM regress_parity_reader;
DROP ROLE regress_parity_reader;
-- The same through a parent of the managed table.
CREATE TABLE parity_parent (id int, grp text, val bigint) PARTITION BY LIST (id);
CREATE TABLE parity_beside PARTITION OF parity_parent FOR VALUES IN (1);
CREATE TABLE parity_child PARTITION OF parity_parent DEFAULT USING lakehouse WITH (
    table = 'ns.parity_child', endpoint = 'http://127.0.0.1:9', write_mode = 'cow');
CREATE TEMP TABLE parity_saved AS SELECT '(0,1)'::tid AS row_id;
EXPLAIN (COSTS OFF) DELETE FROM parity_parent WHERE ctid = '(0,1)';
EXPLAIN (COSTS OFF) DELETE FROM parity_parent p USING parity_saved s WHERE p.ctid = s.row_id;
EXPLAIN (COSTS OFF) DELETE FROM parity_parent WHERE ctid::text = '(0,1)' RETURNING ctid;
-- Not refused when the conditions leave only the heap partition beside it.
EXPLAIN (COSTS OFF) DELETE FROM parity_parent WHERE id = 1 AND ctid = '(0,1)';
EXPLAIN (COSTS OFF) DELETE FROM parity_beside WHERE id = 1 AND ctid = '(0,1)';
-- A generic plan does not know the partition: it keeps the managed one.
PREPARE parity_by_key(int) AS DELETE FROM parity_parent WHERE id = $1 AND ctid = '(0,1)';
SET plan_cache_mode = force_custom_plan;
EXPLAIN (COSTS OFF) EXECUTE parity_by_key(1);
SET plan_cache_mode = force_generic_plan;
EXPLAIN (COSTS OFF) EXECUTE parity_by_key(1);
RESET plan_cache_mode;
DEALLOCATE parity_by_key;
DROP TABLE parity_saved, parity_parent;
CREATE TABLE parity_heap_parent (id int);
CREATE TABLE parity_heir (CHECK (id < 100)) INHERITS (parity_heap_parent) USING lakehouse WITH (
    table = 'ns.parity_heir', endpoint = 'http://127.0.0.1:9', write_mode = 'cow');
EXPLAIN (COSTS OFF) DELETE FROM parity_heap_parent WHERE ctid = '(0,1)';
-- An inheritance child counts even when its CHECK constraint excludes it.
EXPLAIN (COSTS OFF) DELETE FROM parity_heap_parent WHERE id = 150;
EXPLAIN (COSTS OFF) DELETE FROM parity_heap_parent WHERE id = 150 AND ctid = '(0,1)';
-- Two levels down, and in one of two WITH queries.
CREATE TABLE parity_top (id int);
ALTER TABLE parity_heap_parent INHERIT parity_top;
EXPLAIN (COSTS OFF) DELETE FROM parity_top WHERE ctid = '(0,1)';
EXPLAIN (COSTS OFF) WITH a AS (DELETE FROM parity_top WHERE id = 1 RETURNING ctid),
    b AS (DELETE FROM parity_top WHERE ctid = '(0,1)' RETURNING id) SELECT FROM a, b;
EXPLAIN (COSTS OFF) WITH a AS (DELETE FROM parity_top WHERE id = 1),
    b AS (DELETE FROM ONLY parity_top WHERE ctid = '(0,1)') SELECT;
ALTER TABLE parity_heap_parent NO INHERIT parity_top;
DROP TABLE parity_top;
EXPLAIN (COSTS OFF) DELETE FROM ONLY parity_heap_parent WHERE ctid = '(0,1)';
DROP TABLE parity_heir, parity_heap_parent;
-- Without a managed table below the parent, only the partitions left after
-- pruning are locked.
CREATE TABLE parity_heaps (id int) PARTITION BY LIST (id);
CREATE TABLE parity_heaps_1 PARTITION OF parity_heaps FOR VALUES IN (1);
CREATE TABLE parity_heaps_2 PARTITION OF parity_heaps FOR VALUES IN (2);
BEGIN;
EXPLAIN (COSTS OFF) DELETE FROM parity_heaps WHERE id = 1 AND ctid = '(0,1)';
SELECT relation::regclass, mode FROM pg_locks
WHERE pid = pg_backend_pid() AND relation IN ('parity_heaps_1'::regclass, 'parity_heaps_2'::regclass)
    AND mode = 'RowExclusiveLock' ORDER BY 1;
COMMIT;
DROP TABLE parity_heaps;
-- A partitioned table's access method is only the default of its partitions.
CREATE TABLE parity_named (id int) PARTITION BY LIST (id) USING lakehouse;
CREATE TABLE parity_named_1 PARTITION OF parity_named FOR VALUES IN (1) USING heap;
EXPLAIN (COSTS OFF) DELETE FROM parity_named WHERE ctid = '(0,1)';
DROP TABLE parity_named;
-- A materialized view can be managed too.
CREATE MATERIALIZED VIEW parity_view USING lakehouse WITH (
    table = 'ns.parity_view', endpoint = 'http://127.0.0.1:9', write_mode = 'staged') AS SELECT 1 AS id;
EXPLAIN (COSTS OFF) SELECT * FROM parity_view WHERE ctid = '(0,1)';
DROP MATERIALIZED VIEW parity_view;
-- A heap table keeps its TID scan.
CREATE TEMP TABLE parity_heap (id int);
EXPLAIN (COSTS OFF) DELETE FROM parity_heap WHERE ctid = '(0,1)';
-- Also when the statement reads a managed table.
EXPLAIN (COSTS OFF) DELETE FROM parity_heap h USING parity_cow c WHERE h.ctid = '(0,1)' AND c.id = h.id;
-- A rule can put one WITH query that changes data inside another.
CREATE TEMP VIEW parity_ruled AS SELECT 1 AS id;
CREATE RULE parity_rule AS ON DELETE TO parity_ruled DO INSTEAD
    WITH x AS (DELETE FROM parity_cow WHERE ctid = '(0,1)') DELETE FROM parity_heap WHERE id = 1;
EXPLAIN (COSTS OFF) WITH a AS (DELETE FROM parity_ruled) SELECT 1;
CREATE OR REPLACE RULE parity_rule AS ON DELETE TO parity_ruled DO INSTEAD
    WITH x AS (DELETE FROM parity_cow WHERE ctid::text = '(0,1)') DELETE FROM parity_heap WHERE ctid = '(0,1)';
EXPLAIN (COSTS OFF) WITH a AS (DELETE FROM parity_ruled) SELECT 1;
DROP VIEW parity_ruled;
DROP TABLE parity_heap;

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
