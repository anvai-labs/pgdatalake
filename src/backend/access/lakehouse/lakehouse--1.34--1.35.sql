-- 1.35: a dropped managed table takes its legacy ledger rows with it
-- (spec 22, the reviews of #199). lakehouse.managed_tables_drop_gc removed
-- the attach row but left the table's lakehouse_delta_segments rows behind:
-- unreachable rows (the publisher's discovery selected a relid nothing could
-- open, cycle after cycle), and nothing a table recreated under the same
-- name could ever see (it has a new OID). Legacy rows only (authority_id IS
-- NULL): capture-bound rows belong to the certified publication ledger and
-- its members reference them. Unpublished staged rows go with the table they
-- belonged to, as TRUNCATE already does; data already published stays in the
-- remote table's history.
--
-- The 1.34 body (the v3 tombstones, then the capture state, then the attach
-- row; 1.33's drop collector discards a pending tombstone before the state
-- row it references) plus the legacy ledger rows.
CREATE OR REPLACE FUNCTION lakehouse.managed_tables_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lakehouse.managed_v3_tombstones
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.lakehouse_delta_segments
    WHERE authority_id IS NULL AND relid IN (
        SELECT objid::oid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_capture_state
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_tables
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
END $$;
COMMENT ON FUNCTION lakehouse.managed_tables_drop_gc() IS
    'sql_drop event trigger: a dropped managed table loses its attach row, its capture state, its v3 tombstones and its legacy ledger rows (spec 22, #199 reviews)';
