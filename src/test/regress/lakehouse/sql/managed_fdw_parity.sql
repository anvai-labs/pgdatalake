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

-- Slice 3: TRUNCATE is refused loudly (0A000): a local-only reset would keep
-- the published base pin, committed deltas and PRE_COMMIT-captured rows.
BEGIN;
CREATE TABLE parity_trunc (id int) USING lakehouse WITH (
    table = 'ns.parity_trunc',
    endpoint = 'http://127.0.0.1:9',
    write_mode = 'staged'
);
INSERT INTO parity_trunc VALUES (1), (2), (3);
SELECT count(*) AS before_trunc FROM parity_trunc;
TRUNCATE parity_trunc;
ROLLBACK;

-- ON COMMIT DELETE ROWS hits the same callback: must fail loudly, not
-- silently keep the staged rows that PRE_COMMIT already captured.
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
