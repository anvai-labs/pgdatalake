-- The event is the portable record. PostgreSQL materializes the stable,
-- frequently scanned training features once at ingestion. Historical rows
-- retain NULL measurements. All features belong to one execution.
ALTER TABLE lakehouse.query_stats
    ADD COLUMN reader_event jsonb,
    ADD COLUMN hash_joins integer GENERATED ALWAYS AS
        ((reader_event #>> '{shape,hash_joins}')::integer) STORED,
    ADD COLUMN executor_active_ms double precision GENERATED ALWAYS AS
        (((reader_event #>> '{executor,active_ns}')::bigint / 1000000.0)::double precision) STORED,
    ADD COLUMN origin_gets bigint GENERATED ALWAYS AS
        (CASE WHEN (reader_event #>> '{coverage,parallel_plan}')::boolean IS FALSE THEN
         (reader_event #>> '{origin,whole_get}')::bigint +
         (reader_event #>> '{origin,range_get}')::bigint +
         (reader_event #>> '{origin,stream_get}')::bigint END) STORED,
    ADD COLUMN origin_bytes bigint GENERATED ALWAYS AS
        (CASE WHEN (reader_event #>> '{coverage,parallel_plan}')::boolean IS FALSE THEN
         (reader_event #>> '{origin,whole_bytes}')::bigint +
         (reader_event #>> '{origin,range_bytes}')::bigint +
         (reader_event #>> '{origin,stream_bytes}')::bigint END) STORED,
    ADD COLUMN row_groups_examined bigint GENERATED ALWAYS AS
        (CASE WHEN (reader_event #>> '{coverage,fdw_scans}')::integer > 0
              AND (reader_event #>> '{coverage,parallel_plan}')::boolean IS FALSE THEN
            (reader_event #>> '{coverage,row_groups_examined}')::bigint END) STORED,
    ADD COLUMN row_groups_pruned bigint GENERATED ALWAYS AS
        (CASE WHEN (reader_event #>> '{coverage,fdw_scans}')::integer > 0
              AND (reader_event #>> '{coverage,parallel_plan}')::boolean IS FALSE THEN
            (reader_event #>> '{coverage,row_groups_pruned}')::bigint END) STORED;

CREATE OR REPLACE FUNCTION lakehouse.flush_query_stats(
    OUT archived integer, OUT snapshot_id bigint, OUT state text)
RETURNS record
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse, pg_temp
AS $$
DECLARE
    v_archived bigint := 0;
    v_segs int;
    v_snap bigint;
    v_pubstate text;
BEGIN
    IF to_regclass('lakehouse.query_stats_archive') IS NULL THEN
        archived := 0; snapshot_id := NULL; state := 'no archive';
        RETURN;
    END IF;

    -- publish anything staged by a PREVIOUS call: the publisher cannot
    -- emit segments staged in its own (still uncommitted) transaction,
    -- so a row drained on call N publishes on call N+1
    SELECT pub.published_segments, pub.snapshot_id, pub.state
        INTO v_segs, v_snap, v_pubstate
        FROM lakehouse.publish_table('lakehouse.query_stats_archive') pub;

    -- The managed writer supports a UTF-8 string for the portable JSON event.
    -- Keep enriched samples locally when an existing archive has the v1 schema.
    IF NOT EXISTS (
        SELECT FROM (VALUES
            ('reader_event', 'text'::pg_catalog.regtype), ('hash_joins', 'integer'::pg_catalog.regtype),
            ('executor_active_ms', 'double precision'::pg_catalog.regtype), ('origin_gets', 'bigint'::pg_catalog.regtype),
            ('origin_bytes', 'bigint'::pg_catalog.regtype), ('row_groups_examined', 'bigint'::pg_catalog.regtype),
            ('row_groups_pruned', 'bigint'::pg_catalog.regtype)
        ) required(name, typ)
        WHERE NOT EXISTS (SELECT FROM pg_attribute
            WHERE attrelid = 'lakehouse.query_stats_archive'::pg_catalog.regclass AND NOT attisdropped
              AND attname = required.name AND atttypid = required.typ)
    ) THEN
        WITH moved AS (
            DELETE FROM lakehouse.query_stats RETURNING *
        ), ins AS (
            INSERT INTO lakehouse.query_stats_archive
                (captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans, reader_event,
                 hash_joins, executor_active_ms, origin_gets, origin_bytes, row_groups_examined, row_groups_pruned)
            SELECT captured_at AT TIME ZONE 'UTC', dbid::bigint, userid::bigint,
                   queryid, rows, total_ms, foreign_scans, reader_event::pg_catalog.text,
                   hash_joins, executor_active_ms, origin_gets, origin_bytes, row_groups_examined, row_groups_pruned FROM moved
            RETURNING 1
        ) SELECT count(*) INTO v_archived FROM ins;
    ELSE
        WITH moved AS (
            DELETE FROM lakehouse.query_stats WHERE reader_event IS NULL RETURNING *
        ), ins AS (
            INSERT INTO lakehouse.query_stats_archive
                (captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans)
            SELECT captured_at AT TIME ZONE 'UTC', dbid::bigint, userid::bigint,
                   queryid, rows, total_ms, foreign_scans FROM moved
            RETURNING 1
        ) SELECT count(*) INTO v_archived FROM ins;
    END IF;

    IF v_pubstate = 'published' THEN
        archived := v_segs; snapshot_id := v_snap; state := 'published';
    ELSIF v_archived > 0 THEN
        archived := v_archived; snapshot_id := NULL; state := 'staged';
    ELSIF EXISTS (SELECT FROM lakehouse.query_stats WHERE reader_event IS NOT NULL) THEN
        archived := 0; snapshot_id := NULL; state := 'archive needs v1 reader columns';
    ELSE
        archived := 0; snapshot_id := NULL; state := 'no change';
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION lakehouse.share_query_stats_with_operator(
    OUT shared integer, OUT snapshot_id bigint, OUT state text)
RETURNS record
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse, pg_temp
AS $$
DECLARE
    v_granted boolean;
    r record;
BEGIN
    SELECT granted INTO v_granted FROM lakehouse.telemetry_consent WHERE id;
    IF v_granted IS DISTINCT FROM true THEN
        RAISE EXCEPTION
            USING ERRCODE = '55000',
            MESSAGE = 'operator telemetry sharing is not consented',
            HINT = 'an admin must call lakehouse.grant_operator_telemetry(endpoint)';
    END IF;
    -- A tenant's raw event archive is private even under the v1 operator grant.
    IF to_regclass('lakehouse.query_stats_archive') IS NULL THEN
        shared := 0; snapshot_id := NULL; state := 'no archive';
        RETURN;
    END IF;
    LOCK TABLE lakehouse.query_stats_archive IN ACCESS SHARE MODE;
    IF EXISTS (SELECT FROM pg_attribute
               WHERE attrelid = to_regclass('lakehouse.query_stats_archive')
                 AND attname = 'reader_event' AND NOT attisdropped) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'the reader event archive is tenant-private';
    END IF;
    SELECT * INTO r FROM lakehouse.flush_query_stats();
    shared := r.archived;
    snapshot_id := r.snapshot_id;
    state := r.state;
    -- stamp the ledger only when rows actually moved to the archive
    IF r.archived > 0 THEN
        UPDATE lakehouse.telemetry_consent SET shared_at = now() WHERE id;
    END IF;
END;
$$;
