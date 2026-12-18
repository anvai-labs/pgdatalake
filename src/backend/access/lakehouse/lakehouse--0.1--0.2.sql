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
-- then certifies that pin. The dispatcher judged the carrier against the
-- claim's own input digest before calling; the evidence body stands in for
-- the request the tail took, and nothing is sent. A repeated call with the
-- same snapshot returns the member count, so a lost reply changes nothing.
-- It runs as its owner: grant EXECUTE to the dispatcher's role alone.
CREATE FUNCTION lakehouse.adopt_carried_publication(
    op uuid, generation bigint, snapshot bigint, parent bigint, carrier_operation uuid)
RETURNS integer LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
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
        'input-sha256', encode(claim.input_digest, 'hex'), 'snapshot', snapshot, 'parent', parent);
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
       AND segment.authority_id = claim.authority_id AND segment.table_uuid = claim.table_uuid
       AND segment.relid = claim.relid AND NOT segment.published;
    GET DIAGNOSTICS completed = ROW_COUNT;
    IF members = 0 OR completed <> members THEN
        RAISE EXCEPTION 'carried publication members do not match pending ledger rows'
            USING ERRCODE = '55000';
    END IF;
    UPDATE lakehouse.publication_claims SET verified_snapshot_id = snapshot WHERE operation_id = op;
    RETURN members;
END $$;

REVOKE ALL ON FUNCTION lakehouse.adopt_carried_publication(uuid, bigint, bigint, bigint, uuid)
    FROM PUBLIC;

-- The native dispatcher's job carries the chain: the scope function as 0.1
-- defines it, with what the ledger knows about main added to the job. Both
-- loads of one dispatch read it, so a chain that changes in between fails
-- the scope comparison like any other change.
CREATE OR REPLACE FUNCTION lakehouse.load_native_send_scope(op uuid, generation bigint)
RETURNS TABLE(job_json jsonb, approved_target jsonb, source_relid oid, mapping_id oid,
              server_id oid, expires_unix_seconds bigint, claim_digest bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    approval record;
    binding lakehouse.publication_binding_descriptor;
    target jsonb;
    chain record;
BEGIN
    SELECT c.* INTO claim FROM lakehouse.publication_claims c
    WHERE c.operation_id = op AND c.capture_binding_id IS NOT NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed send requires an approved role-specific credential mapping'
            USING ERRCODE = '42501';
    END IF;
    SELECT g.approved_target, g.mapping_id, m.umserver,
           floor(extract(epoch FROM g.expires_at))::bigint AS expiry
    INTO approval
    FROM lakehouse.publication_native_send_grants g
    JOIN pg_catalog.pg_user_mapping m ON m.oid = g.mapping_id AND m.umuser = g.worker_role
    JOIN pg_catalog.pg_foreign_server srv ON srv.oid = m.umserver
    JOIN pg_catalog.pg_roles r ON r.oid = g.worker_role
    WHERE g.binding_id = claim.capture_binding_id AND r.rolname = session_user
      AND g.expires_at > clock_timestamp()
    FOR SHARE OF g, m, srv;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed send requires an approved role-specific credential mapping'
            USING ERRCODE = '42501';
    END IF;
    SELECT d.* INTO binding FROM lakehouse.get_publication_send_binding(op, generation) d;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed send has no acquired operation' USING ERRCODE = '55000';
    END IF;
    target := jsonb_build_object(
        'binding', jsonb_build_object('authority_id', binding.authority_id, 'binding_id', binding.binding_id,
            'incarnation_id', binding.incarnation_id, 'binding_generation', binding.binding_generation),
        'table_uuid', binding.table_uuid, 'table_root', binding.storage_root,
        'schema_id', binding.schema_id, 'spec_id', binding.spec_id, 'ref_name', binding.ref_name,
        'catalog_endpoint', binding.catalog_endpoint, 'catalog_prefix', binding.catalog_prefix,
        'namespace', binding.namespace_components, 'table_name', binding.table_name,
        'object_endpoint', binding.object_endpoint, 's3_region', binding.s3_region);
    IF approval.approved_target IS DISTINCT FROM target THEN
        RAISE EXCEPTION 'managed send approval disagrees with the exact target' USING ERRCODE = '42501';
    END IF;
    SELECT * INTO chain FROM lakehouse.load_managed_publication_chain(op);
    RETURN QUERY SELECT jsonb_build_object(
        'target', target, 'operation_id', claim.operation_id, 'owner_generation', claim.owner_generation,
        'input_digest', encode(claim.input_digest, 'hex'),
        'chain', jsonb_build_object('anchor', chain.anchor_snapshot,
                                    'verified', to_jsonb(chain.verified_snapshots)),
        'observation', jsonb_build_object(
            'mode', 'send', 'operation_id', op, 'binding_id', claim.capture_binding_id, 'owner_generation', generation)),
        approval.approved_target, claim.relid, approval.mapping_id, approval.umserver, approval.expiry,
        claim.input_digest;
END $$;

REVOKE ALL ON FUNCTION lakehouse.load_managed_publication_chain(uuid) FROM PUBLIC;

-- lakehouse.start_publisher() is an operator action: it registers the worker
-- that publishes every staged table with stored credentials. 0.1 left it
-- executable by PUBLIC. The C function returns false in recovery, so a
-- standby session cannot pre-register a worker that would start at promotion.
REVOKE ALL ON FUNCTION lakehouse.start_publisher() FROM PUBLIC;