-- Experimental local capture. This ledger is separate from append work so
-- no existing publisher can interpret a tombstone as an append segment.
CREATE TABLE lakehouse.managed_v3_tombstones (
    relid oid PRIMARY KEY REFERENCES lakehouse.managed_capture_state (relid),
    operation_id uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() UNIQUE,
    binding_id uuid NOT NULL,
    authority_id uuid NOT NULL,
    table_uuid uuid NOT NULL,
    parent_snapshot_id bigint NOT NULL CHECK (parent_snapshot_id > 0),
    data_file bytea NOT NULL CHECK (octet_length(data_file) BETWEEN 1 AND 4096),
    data_sequence_number bigint NOT NULL CHECK (data_sequence_number >= 0),
    row_position bigint NOT NULL CHECK (row_position >= 0),
    FOREIGN KEY (binding_id, relid, authority_id, table_uuid)
        REFERENCES lakehouse.managed_capture_bindings (binding_id, relid, authority_id, table_uuid)
) USING heap;

REVOKE ALL ON lakehouse.managed_v3_tombstones FROM PUBLIC;

CREATE FUNCTION lakehouse.guard_managed_v3_tombstone_binding() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.active_binding_id IS DISTINCT FROM OLD.active_binding_id
       AND EXISTS (SELECT 1 FROM lakehouse.managed_v3_tombstones WHERE relid = OLD.relid) THEN
        RAISE EXCEPTION 'managed v3 tombstone must be reconciled before changing its binding'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END $$;

REVOKE ALL ON FUNCTION lakehouse.guard_managed_v3_tombstone_binding() FROM PUBLIC;

CREATE TRIGGER guard_managed_v3_tombstone_binding
    BEFORE UPDATE ON lakehouse.managed_capture_state
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_managed_v3_tombstone_binding();

-- Dropping a relation discards its pending tombstone with its capture state.
-- The ledger's relid references that state row, so the tombstone goes first.
-- Only this collector deletes a capture-state row: the revoke path updates
-- the binding, which the trigger above refuses while a tombstone is pending.
CREATE OR REPLACE FUNCTION lakehouse.managed_tables_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lakehouse.managed_v3_tombstones
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects() WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_capture_state
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects() WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_tables
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects() WHERE object_type = 'table');
END $$;
