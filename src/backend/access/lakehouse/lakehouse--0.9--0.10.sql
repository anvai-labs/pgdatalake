-- From 0.9 to 0.10 (2026-12-25): a publish deletes the ledger rows it
-- published (spec 15 section 4.3), so an empty ledger no longer shows that nothing
-- was published. The enrollment that requires that asks for the published
-- base as well.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.10'" to load this file. \quit

CREATE OR REPLACE FUNCTION lakehouse.enroll_managed_capture_with_anchor(
    target regclass, target_identity text, server_name text, incarnation_id uuid,
    binding_id uuid, authority_id uuid, table_uuid uuid, storage_root text,
    schema_id integer, spec_id integer, anchor_snapshot bigint)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF anchor_snapshot IS NULL OR anchor_snapshot <= 0 THEN
        RAISE EXCEPTION 'managed read enrollment requires a positive retained snapshot'
            USING ERRCODE = '22023';
    END IF;

    -- Enrollment serializes against capture and verifies READ COMMITTED.
    PERFORM lakehouse.enroll_managed_capture(target, target_identity, server_name,
        incarnation_id, binding_id, 1, authority_id, table_uuid, storage_root, schema_id, spec_id);
    IF EXISTS (SELECT FROM lakehouse.lakehouse_delta_segments s WHERE s.relid = target) THEN
        RAISE EXCEPTION 'managed read enrollment requires an empty source ledger'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (SELECT FROM lakehouse.managed_tables t
               WHERE t.relid = target AND t.base_snapshot_id IS NOT NULL) THEN
        RAISE EXCEPTION 'managed read enrollment requires a table without a published base'
            USING ERRCODE = '55000',
                  DETAIL = 'A legacy publish or adopt_base has set it.',
                  HINT = 'Use lakehouse.enroll_managed_capture, then lakehouse.reenrol_managed_capture at the head of the lake''s table.';
    END IF;
    INSERT INTO lakehouse.managed_read_anchors VALUES (binding_id, anchor_snapshot);
END $$;
