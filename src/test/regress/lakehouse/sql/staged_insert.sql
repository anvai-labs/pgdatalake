-- P3 core (spec 15 §3/§7.2 D1-rev): staged-INSERT mode. Durability is
-- LOCAL — the delta-segments table — so an unreachable catalog must NOT
-- block the commit (COW structurally cannot do this; this test runs
-- against a dead endpoint ON PURPOSE).
CREATE EXTENSION IF NOT EXISTS lakehouse;
SELECT lakehouse.version();

SET lakehouse.write_mode = 'staged';

CREATE TABLE stg (id bigint, name text) USING lakehouse;
CREATE FOREIGN DATA WRAPPER staged_wrapper HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER unreachable_srv FOREIGN DATA WRAPPER staged_wrapper
    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'wh',
             s3_endpoint 'http://s3:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER unreachable_srv;
SELECT lakehouse.attach_table('stg'::regclass, 'analytics.staged_offline', 'unreachable_srv');

-- inserts stage locally; NO remote session is opened in staged mode
INSERT INTO stg SELECT g, 's-'||g FROM generate_series(1, 3) g;

-- read-your-writes: served from the delta segments (MVCC gives us
-- cross-transaction staged visibility for free)
SELECT id, name FROM stg ORDER BY id;

-- exactly ONE unpublished segment captured the batch
SELECT count(*) AS segments, bool_and(NOT published) AS all_unpublished
    FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'stg'::regclass;

-- payload is a JSON array of 3 row arrays
SELECT convert_from(payload,'UTF8') LIKE '[%' AS payload_is_json_array,
       length(convert_from(payload,'UTF8')) > 10 AS payload_has_content
    FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'stg'::regclass;

-- second transaction: more rows land as a SECOND segment; both visible
INSERT INTO stg VALUES (4, 's-4');
SELECT id, name FROM stg ORDER BY id;
SELECT count(*) AS segments
    FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'stg'::regclass;

-- R2 (spec 15): a TABLE-LEVEL write_mode sticks over the session GUC —
-- including when the reloption carries NO identity keys. CREATE-time
-- write_mode alone is legal per the reloption validator, and ALTER
-- TABLE SET is its post-create form; both must win over the session
-- GUC ('cow' here). Prove it the offline way: staged mode opens NO
-- remote session, so this INSERT succeeds against the DEAD endpoint
-- (in COW it would error with a connection failure).
RESET lakehouse.write_mode;
CREATE TABLE stg_r2 (id bigint, val text) USING lakehouse;
SELECT lakehouse.attach_table('stg_r2'::regclass, 'analytics.staged_r2', 'unreachable_srv');
ALTER TABLE stg_r2 SET (write_mode = 'staged');
INSERT INTO stg_r2 SELECT g, 'r-'||g FROM generate_series(1, 3) g;
SELECT count(*) AS segments, bool_and(NOT published) AS all_unpublished
    FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'stg_r2'::regclass;
SELECT id, val FROM stg_r2 ORDER BY id;

-- BULK CAPTURE (spec 16 blocker 2): one transaction inserting into MORE
-- than 64 staged relations must capture EVERY relation. The former
-- pre-commit collector (a fixed 64-slot entry array) silently dropped
-- entry 65 onward: rows committed in Postgres but never written to the
-- delta ledger — silent data loss on exactly the workload staging is
-- built for (bulk multi-table loads).
RESET lakehouse.write_mode;
SET lakehouse.write_mode = 'staged';
DO $bulk$
BEGIN
  FOR i IN 1..65 LOOP
    EXECUTE format('CREATE TABLE bulk_%s (id bigint, v text) USING lakehouse', i);
    EXECUTE format('SELECT lakehouse.attach_table(%L::regclass, %L, %L)',
                   'bulk_' || i, 'analytics.bulk_' || i, 'unreachable_srv');
  END LOOP;
END $bulk$;
BEGIN;
DO $bulk$
BEGIN
  FOR i IN 1..65 LOOP
    EXECUTE format('INSERT INTO bulk_%s VALUES (%s, %L)', i, i, 'b-' || i);
  END LOOP;
END $bulk$;
COMMIT;

-- ALL 65 relations must carry exactly one unpublished ledger segment
SELECT count(DISTINCT s.relid) AS bulk_rels_captured
FROM lakehouse.lakehouse_delta_segments s
JOIN pg_class c ON c.oid = s.relid
WHERE c.relname LIKE 'bulk%';
SELECT count(*) AS bulk_segments
FROM lakehouse.lakehouse_delta_segments s
JOIN pg_class c ON c.oid = s.relid
WHERE c.relname LIKE 'bulk%';

-- read-your-writes holds for the LAST created relation too
SELECT count(*) AS bulk_65_rows FROM bulk_65;

-- Force a parameterized inner scan to rewind both committed segments and
-- this transaction's own rows. Keep the duplicate in each result.
BEGIN;
INSERT INTO stg VALUES (2, 'own-duplicate');
SET LOCAL enable_material = off;
SET LOCAL enable_memoize = off;
DO $rewind$
DECLARE
    results text[];
BEGIN
    SELECT array_agg(exact::text ORDER BY lower_bound) INTO results
    FROM (VALUES (0), (2)) AS requested(lower_bound)
    CROSS JOIN LATERAL (
        SELECT array_agg(id ORDER BY id) AS exact
        FROM stg WHERE id >= requested.lower_bound
    ) AS scanned;

    IF results IS DISTINCT FROM ARRAY['{1,2,2,3,4}', '{2,2,3,4}'] THEN
        RAISE EXCEPTION 'staged scan lost rows on rescan: %', results;
    END IF;
END
$rewind$;
ROLLBACK;

-- Both identity and published base use the attachment primary key.
BEGIN;
DO $attachment$
BEGIN
    PERFORM id FROM stg LIMIT 1;
    IF pg_stat_get_xact_numscans('lakehouse.managed_tables'::regclass) <> 0 THEN
        RAISE EXCEPTION 'sequential attachment lookup';
    END IF;
END
$attachment$;
ROLLBACK;

-- More than one fetch of the serial ledger. A malformed last payload
-- must fail even when the reader would otherwise stop after one row.
BEGIN;
INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
SELECT 'stg'::regclass, convert_to(format('[[%s,"ok"]]', i), 'UTF8'), 1
FROM generate_series(101, 180) i;
DO $segments$
DECLARE
    n int;
BEGIN
    SELECT count(name) INTO n FROM stg WHERE id > 100;
    IF n <> 80 THEN
        RAISE EXCEPTION 'staged scan lost rows across fetches';
    END IF;
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg'::regclass, convert_to('[[181,"ok"]]', 'UTF8') || decode('0078', 'hex'), 1);
    BEGIN
        PERFORM id FROM stg LIMIT 1;
        RAISE EXCEPTION 'staged scan accepted a truncated last payload';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        NULL;
    END;
END
$segments$;
ROLLBACK;

-- Materialized overlay rows respect work_mem. One large segment must
-- spill before LIMIT can return its first row. Then rewind without SPI.
BEGIN;
INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
SELECT 'stg'::regclass,
       convert_to(json_agg(json_build_array(i, repeat('x', 512)) ORDER BY i)::text, 'UTF8'),
       2048 FROM generate_series(101, 2148) i;
SET LOCAL work_mem = '64kB';
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL enable_memoize = off;
SET LOCAL enable_material = off;
SET LOCAL enable_seqscan = off;
SET LOCAL temp_file_limit = 0;
-- A narrow projection fits in memory even when discarded text would spill.
-- The final omitted cell must still be validated before LIMIT returns.
DO $projection$
DECLARE
    n bigint;
BEGIN
    SELECT sum(id) INTO n FROM stg WHERE id > 100;
    IF n IS DISTINCT FROM 2302976 THEN
        RAISE EXCEPTION 'unexpected staged projection sum %', n;
    END IF;
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg'::regclass, convert_to('[[2149,false]]', 'UTF8'), 1);
    BEGIN
        PERFORM id FROM stg LIMIT 1;
        RAISE EXCEPTION 'staged projection skipped malformed cell';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        NULL;
    END;
    DELETE FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'stg'::regclass AND payload = convert_to('[[2149,false]]', 'UTF8');
END
$projection$;
DO $limit$
BEGIN
    PERFORM name FROM stg LIMIT 1;
    RAISE EXCEPTION 'large staged scan bypassed the temporary file limit';
EXCEPTION WHEN configuration_limit_exceeded THEN
    NULL;
END
$limit$;
SET LOCAL temp_file_limit = -1;
DO $spill$
DECLARE
    sums bigint[];
BEGIN
    SELECT array_agg(n ORDER BY threshold) INTO sums
    FROM (VALUES (100), (1124)) AS requested(threshold)
    CROSS JOIN LATERAL (
        SELECT sum(length(name)) AS n FROM stg WHERE id > requested.threshold
    ) AS scanned;
    IF sums IS DISTINCT FROM ARRAY[1048576,524288]::bigint[] THEN
        RAISE EXCEPTION 'unexpected spilled rescan result %', sums;
    END IF;
END
$spill$;
ROLLBACK;

-- Cross vector boundaries with a partially consumed rescan, NULLs, empty
-- strings, signed extremes and a string larger than the batch target.
BEGIN;
CREATE TABLE stg_mix (id bigint, flag boolean, note text) USING lakehouse;
DO $mixed$
DECLARE
    mismatch boolean;
    first_values text[];
BEGIN
    PERFORM lakehouse.attach_table('stg_mix'::regclass, 'analytics.mix', 'unreachable_srv');
    CREATE TEMP TABLE expected_mix ON COMMIT DROP AS
    SELECT CASE WHEN i = 1 THEN '-9223372036854775808'::bigint
                WHEN i = 2 THEN '9223372036854775807'::bigint
                WHEN i % 13 = 0 THEN NULL ELSE i END AS id,
           CASE WHEN i % 7 <> 0 THEN i % 2 = 0 END AS flag,
           CASE WHEN i = 131 THEN repeat('a', 100000)
                WHEN i % 11 = 0 THEN NULL
                WHEN i % 3 = 0 THEN '' ELSE i::text END AS note
    FROM generate_series(1, 301) i;
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    SELECT 'stg_mix'::regclass,
           convert_to(json_agg(json_build_array(id, flag, note) ORDER BY id)::text, 'UTF8'),
           301 FROM expected_mix;
    SELECT EXISTS ((TABLE expected_mix EXCEPT ALL TABLE stg_mix)
                   UNION ALL (TABLE stg_mix EXCEPT ALL TABLE expected_mix)) INTO mismatch;
    IF mismatch THEN
        RAISE EXCEPTION 'staged batch changed a value';
    END IF;
    SELECT array_agg(note ORDER BY n) INTO first_values
    FROM (VALUES (4), (8), (4)) AS outer_rows(n)
    CROSS JOIN LATERAL
        (SELECT note FROM stg_mix WHERE id = n LIMIT 1) AS inner_row;
    IF first_values IS DISTINCT FROM ARRAY['4','4','8'] THEN
        RAISE EXCEPTION 'staged rewind lost the first batch';
    END IF;
END
$mixed$;
ROLLBACK;

-- Keep narrowing at delivery even when the entire batch has been validated.
BEGIN;
CREATE TABLE stg_narrow (k smallint, t time(3), b bytea) USING lakehouse;
DO $narrow$
DECLARE
    first_k smallint;
    first_t time;
BEGIN
    PERFORM lakehouse.attach_table('stg_narrow'::regclass, 'analytics.narrow', 'unreachable_srv');
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg_narrow'::regclass, convert_to('[[1,{"t":123456}],[32768,null]]', 'UTF8'), 2);
    SELECT k, t INTO first_k, first_t FROM stg_narrow LIMIT 1;
    IF first_k IS DISTINCT FROM 1 OR first_t IS DISTINCT FROM time '00:00:00.123' THEN
        RAISE EXCEPTION 'wrong first staged row';
    END IF;
    BEGIN
        PERFORM k FROM stg_narrow;
        RAISE EXCEPTION 'staged smallint overflow accepted';
    EXCEPTION WHEN numeric_value_out_of_range THEN
        NULL;
    END;
    UPDATE lakehouse.lakehouse_delta_segments
    SET payload = convert_to('[[1,null,{"b":"\\x41"}],[2,null,{"b":"\\x+1"}]]', 'UTF8')
    WHERE relid = 'stg_narrow'::regclass;
    BEGIN
        PERFORM k FROM stg_narrow WHERE k > 0 LIMIT 1;
        RAISE EXCEPTION 'staged projection accepted a signed hex pair';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN
        NULL;
    END;
END
$narrow$;
ROLLBACK;

-- Compare over-width Arrow text to the type input functions. Only excess
-- spaces can be discarded from varchar and char. A name clips by byte.
BEGIN;
CREATE TABLE stg_width (v varchar(2), c char(2), n name) USING lakehouse;
CREATE TEMP TABLE ref_width (LIKE stg_width) ON COMMIT DROP;
SET LOCAL work_mem = '64kB';
DO $width$
DECLARE
    label text := repeat('a', 64);
BEGIN
    IF getdatabaseencoding() = 'UTF8' THEN
        label := repeat(chr(233), 32);
    END IF;
    PERFORM lakehouse.attach_table('stg_width'::regclass, 'analytics.width', 'unreachable_srv');
    INSERT INTO ref_width VALUES ('ab ', 'cd ', label);
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg_width'::regclass,
            convert_to(json_build_array(json_build_array('ab ', 'cd ', label))::text, 'UTF8'), 1);
    IF EXISTS (TABLE ref_width EXCEPT ALL TABLE stg_width) THEN
        RAISE EXCEPTION 'staged character clipping differs from heap';
    END IF;
    -- Repeat the comparison with an oversized second batch on disk.
    INSERT INTO ref_width VALUES ('xy', 'z', label);
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg_width'::regclass,
            convert_to(json_build_array(json_build_array('xy' || repeat(' ', 80000),
                                                         'z  ', label))::text, 'UTF8'), 1);
    IF EXISTS (TABLE ref_width EXCEPT ALL TABLE stg_width) THEN
        RAISE EXCEPTION 'spilled character clipping differs from heap';
    END IF;
    DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = 'stg_width'::regclass;
    INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
    VALUES ('stg_width'::regclass, convert_to('[["abx",null,null]]', 'UTF8'), 1);
    BEGIN
        PERFORM v FROM stg_width;
        RAISE EXCEPTION 'staged varchar discarded a non-space';
    EXCEPTION WHEN string_data_right_truncation THEN
        NULL;
    END;
    UPDATE lakehouse.lakehouse_delta_segments SET payload = convert_to('[[null,"cdy",null]]', 'UTF8')
    WHERE relid = 'stg_width'::regclass;
    BEGIN
        PERFORM c FROM stg_width;
        RAISE EXCEPTION 'staged char discarded a non-space';
    EXCEPTION WHEN string_data_right_truncation THEN
        NULL;
    END;
END
$width$;
ROLLBACK;

-- #154: infinite date/timestamp values must be refused at the row emitter
-- (the pre-commit capture), not epoch-shifted into a wrong FINITE value: the
-- date sentinel wraps into year -5877611 and the timestamp sentinel into year
-- -290278, and every later read of the staged rows then errors out. Iceberg has
-- no infinity. In autocommit the INSERT fails; inside a transaction block the
-- error surfaces at COMMIT.
SET lakehouse.write_mode = 'staged';
CREATE TABLE stg_inf (id bigint, d date, ts timestamp, tstz timestamptz) USING lakehouse;
SELECT lakehouse.attach_table('stg_inf'::regclass, 'analytics.staged_inf', 'unreachable_srv');
INSERT INTO stg_inf VALUES (1, '2026-12-04'::date, '2026-12-04 01:02:03'::timestamp, '2026-12-04 01:02:03+00'::timestamptz);
INSERT INTO stg_inf VALUES (2, 'infinity'::date, '2026-12-04'::timestamp, '2026-12-04'::timestamptz);
INSERT INTO stg_inf VALUES (3, '-infinity'::date, '2026-12-04'::timestamp, '2026-12-04'::timestamptz);
INSERT INTO stg_inf VALUES (4, '2026-12-04'::date, 'infinity'::timestamp, '2026-12-04'::timestamptz);
INSERT INTO stg_inf VALUES (5, '2026-12-04'::date, '-infinity'::timestamp, '2026-12-04'::timestamptz);
INSERT INTO stg_inf VALUES (6, '2026-12-04'::date, '2026-12-04'::timestamp, 'infinity'::timestamptz);
INSERT INTO stg_inf VALUES (7, '2026-12-04'::date, '2026-12-04'::timestamp, '-infinity'::timestamptz);
-- every refused INSERT aborted whole: only the finite row is staged
SELECT id, d, ts, tstz FROM stg_inf ORDER BY id;
-- the epoch SHIFT is bounded too: int64 unix micros end at
-- 294247-01-10 04:00:54.775807 UTC. The last representable instant is stored;
-- one microsecond past it overflows into the same unreadable rows, so it is
-- refused with the column named
INSERT INTO stg_inf VALUES (8, '2026-12-04'::date, '294247-01-10 04:00:54.775807'::timestamp, '294247-01-10 04:00:54.775807+00'::timestamptz);
INSERT INTO stg_inf VALUES (9, '2026-12-04'::date, '294247-01-10 04:00:54.775808'::timestamp, '2026-12-04'::timestamptz);
INSERT INTO stg_inf VALUES (10, '2026-12-04'::date, '2026-12-04'::timestamp, '294247-01-10 04:00:54.775808+00'::timestamptz);
SELECT id, d FROM stg_inf ORDER BY id;
-- #183: years before 1 CE are stored as the right day counts; the staged
-- read-back renders them to text for PostgreSQL's input functions, which
-- want ` BC` and have no year 0 (the old renderer printed astronomical years
-- like -0099 / 0000 and every read of the table failed)
INSERT INTO stg_inf VALUES (11, '0100-01-01 BC'::date, '0100-01-01 00:00:00 BC'::timestamp, '0100-01-01 00:00:00+00 BC'::timestamptz);
INSERT INTO stg_inf VALUES (12, '0001-01-01 BC'::date, '0001-01-01 00:00:00 BC'::timestamp, '0001-01-01 00:00:00+00 BC'::timestamptz);
INSERT INTO stg_inf VALUES (13, '0001-01-01'::date, '0001-01-01 00:00:00'::timestamp, '0001-01-01 00:00:00+00'::timestamptz);
INSERT INTO stg_inf VALUES (14, '0002-01-01 BC'::date, '0002-01-01 00:00:00 BC'::timestamp, '0002-01-01 00:00:00+00 BC'::timestamptz);
SELECT id, d, ts, tstz AT TIME ZONE 'UTC' FROM stg_inf WHERE id >= 11 ORDER BY id;
-- the shared row codec (lakehouse_rowcodec.c) refuses NaN floats the same
-- way; the FDW's direct-append band pins the same refusal (module 05b)
CREATE TABLE stg_nan (id bigint, f float8) USING lakehouse;
SELECT lakehouse.attach_table('stg_nan'::regclass, 'analytics.staged_nan', 'unreachable_srv');
INSERT INTO stg_nan VALUES (1, 'NaN'::float8);
INSERT INTO stg_nan VALUES (2, 1.5);
SELECT id, f FROM stg_nan ORDER BY id;
DROP TABLE stg_nan;
RESET lakehouse.write_mode;
DROP TABLE stg_inf;
