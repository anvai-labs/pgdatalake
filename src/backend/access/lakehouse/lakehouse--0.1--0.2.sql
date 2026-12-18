-- From 0.1 to 0.2 (2026-12-18): a bound carrier that a lost WAL tail
-- orphaned is adopted instead of being sent again.
--
-- 04b, "A lost tail on a bound table", stage 1. The dispatcher decides in
-- Rust, with the table metadata it has already loaded. These two functions
-- give it the ledger's knowledge of main and record its decision. Neither
-- contacts the catalog.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.2'" to load this file. \quit

-- What this ledger knows about main for one operation's remote table: the
-- enrollment anchor of the claim's lineage, and the most recent snapshots
-- whose attempts this ledger's own lineage verified there. Another
-- lineage's publications on the same table are not its knowledge. A
-- dispatcher walks main's ancestry from the head and stops at the first of
-- them. A claim without a capture binding has no anchor and knows every
-- publication of its remote table.
CREATE FUNCTION lakehouse.load_managed_publication_chain(op uuid)
RETURNS TABLE(anchor_snapshot bigint, verified_snapshots bigint[])
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    WITH claim AS (
        SELECT c.*, lineage.incarnation_id
          FROM lakehouse.publication_claims c
          LEFT JOIN lakehouse.managed_capture_bindings lineage
            ON lineage.binding_id = c.capture_binding_id
         WHERE c.operation_id = op)
    SELECT (SELECT read_anchor.snapshot_id
              FROM lakehouse.managed_capture_bindings initial
              JOIN lakehouse.managed_read_anchors read_anchor
                ON read_anchor.binding_id = initial.binding_id
             WHERE initial.incarnation_id IS NOT DISTINCT FROM claim.incarnation_id
               AND initial.generation = 1),
           COALESCE((SELECT array_agg(verified.proposed_snapshot_id
                                      ORDER BY verified.proposed_snapshot_id DESC)
                       FROM (SELECT attempt.proposed_snapshot_id
                               FROM lakehouse.publication_attempts attempt
                               JOIN lakehouse.publication_claims done USING (operation_id)
                               LEFT JOIN lakehouse.managed_capture_bindings published
                                 ON published.binding_id = attempt.capture_binding_id
                              WHERE done.authority_id = claim.authority_id
                                AND done.table_uuid = claim.table_uuid
                                AND done.verified_snapshot_id = attempt.proposed_snapshot_id
                                AND published.incarnation_id IS NOT DISTINCT FROM claim.incarnation_id
                              ORDER BY attempt.proposed_snapshot_id DESC
                              LIMIT 512) verified), '{}'::bigint[])
      FROM claim
$$;

-- Record that a carrier on main already holds exactly this operation's
-- members. One transaction: the attempt the tail took, the members published
-- at the carrier's snapshot, and the claim verified there. The managed read
-- then certifies that pin. The evidence body stands in for the request the
-- tail took; nothing is sent. A repeated call with the same snapshot returns
-- the member count, so a lost reply changes nothing.
CREATE FUNCTION lakehouse.adopt_carried_publication(
    op uuid, generation bigint, authority uuid, remote_table uuid,
    snapshot bigint, parent bigint, input_hash bytea, carrier_operation uuid)
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    members integer;
    completed integer;
    evidence jsonb;
BEGIN
    SET LOCAL synchronous_commit TO local;
    SELECT * INTO claim FROM lakehouse.publication_claims WHERE operation_id = op FOR UPDATE;
    IF NOT FOUND OR generation IS DISTINCT FROM claim.owner_generation OR generation = 0 THEN
        RAISE EXCEPTION 'stale publication owner generation' USING ERRCODE = '40001';
    END IF;
    IF snapshot IS NULL OR snapshot <= 0 OR parent IS NULL OR parent <= 0
       OR parent = snapshot OR carrier_operation IS NULL THEN
        RAISE EXCEPTION 'a carried publication needs its snapshot, parent and carrier operation'
            USING ERRCODE = '22023';
    END IF;
    IF (authority, remote_table, input_hash) IS DISTINCT FROM
       (claim.authority_id, claim.table_uuid, claim.input_digest) THEN
        RAISE EXCEPTION 'carried publication evidence does not match the claim'
            USING ERRCODE = '22023';
    END IF;
    SELECT count(*) INTO members FROM lakehouse.publication_members WHERE operation_id = op;
    IF claim.verified_snapshot_id = snapshot THEN
        RETURN members;
    END IF;
    IF claim.verified_snapshot_id IS NOT NULL OR
       EXISTS (SELECT FROM lakehouse.publication_attempts WHERE operation_id = op) THEN
        RAISE EXCEPTION 'publication already has a send intent' USING ERRCODE = '55000';
    END IF;
    evidence := jsonb_build_object(
        'adopted', true, 'carrier-operation', carrier_operation,
        'input-sha256', encode(input_hash, 'hex'), 'snapshot', snapshot, 'parent', parent);
    INSERT INTO lakehouse.publication_attempts
        (operation_id, owner_generation, expected_parent, proposed_snapshot_id, proposal_digest,
         proposal_body, capture_binding_id)
    VALUES (op, generation, parent, snapshot,
            sha256(convert_to(evidence::text, 'UTF8')), convert_to(evidence::text, 'UTF8'),
            claim.capture_binding_id);
    UPDATE lakehouse.lakehouse_delta_segments AS segment
       SET published = true, published_snapshot_id = snapshot
      FROM lakehouse.publication_members AS member
     WHERE member.operation_id = op AND member.seg_id = segment.seg_id
       AND segment.authority_id = authority AND segment.table_uuid = remote_table
       AND segment.relid = claim.relid AND NOT segment.published;
    GET DIAGNOSTICS completed = ROW_COUNT;
    IF members = 0 OR completed <> members THEN
        RAISE EXCEPTION 'carried publication members do not match pending ledger rows'
            USING ERRCODE = '55000';
    END IF;
    UPDATE lakehouse.publication_claims SET verified_snapshot_id = snapshot WHERE operation_id = op;
    RETURN members;
END $$;

REVOKE ALL ON FUNCTION lakehouse.load_managed_publication_chain(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.adopt_carried_publication(
    uuid, bigint, uuid, uuid, bigint, bigint, bytea, uuid) FROM PUBLIC;
