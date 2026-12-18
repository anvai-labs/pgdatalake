-- From 0.2 to 0.3 (2026-12-18): every member of a new bound publication is
-- stamped on its carrier, a bound claim holds at most 256 members, and a
-- carrier refusal holds its operation until the operator decides.
--
-- 04b, "A lost tail on a bound table", stage 2. The send job names the
-- ledger for every claim of at most 256 members, and the dispatcher stamps
-- each member's id and digest beside it
-- (pgdatalake.send-ledger-id, send-segment-ids, send-segment-digests), so a
-- later judge can attribute a carrier member by member. 256 members keep
-- the stamps near 9.5 KiB at the widest ids, in metadata every reader of
-- the table loads.
--
-- A refusal at 0.2 rolled back with the dispatch: discovery kept reporting
-- the claim as 'send', so a scheduler retried it, and a retry after the
-- carrier left the retained metadata would publish its rows again. From
-- 0.3 the dispatcher records the refusal first, discovery reports 'hold',
-- the send scope refuses a held claim, and only the operator releases it.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.3'" to load this file. \quit

-- The update refuses on no publication's shape. A bound claim of more than
-- 256 members can exist only where a database below 0.3 made it, and it is
-- sent unstamped, as then, so nothing strands it: not a claim holding an
-- attempt, and not one a later lost tail returns to unsent.
--
-- Which claims carry stamps: every bound claim, except one of more than 256
-- members, which is sent unstamped and judged by its whole-list input digest.
CREATE FUNCTION lakehouse.publication_stamp_ledger(op uuid)
RETURNS text LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT CASE WHEN count(*) BETWEEN 1 AND 256 THEN lakehouse.ledger_identity()::text END
    FROM lakehouse.publication_members WHERE operation_id = op
$$;
REVOKE ALL ON FUNCTION lakehouse.publication_stamp_ledger(uuid) FROM PUBLIC;

-- Both claim entry points share this function, so the 256-member cap of a
-- bound claim holds for an owner's direct call too. An unbound claim keeps
-- 1,024. The cap binds a new claim only: re-claiming an operation with its
-- own members returns its digest whatever their number, so a claim made
-- below 0.3 is still retryable after the update.
CREATE OR REPLACE FUNCTION lakehouse.claim_publication_inputs(
    op uuid, authority uuid, remote_table uuid, source_rel oid, segments bigint[], binding uuid)
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    stored lakehouse.publication_claims%ROWTYPE;
    ids bigint[];
    n integer;
    digest bytea;
    most integer;
BEGIN
    most := CASE WHEN binding IS NULL THEN 1024 ELSE 256 END;
    IF op IS NULL OR authority IS NULL OR remote_table IS NULL OR source_rel IS NULL
        OR segments IS NULL OR cardinality(segments) < 1 OR array_ndims(segments) <> 1 THEN
        RAISE EXCEPTION 'claim requires a binding and 1 to % segment IDs', most
            USING ERRCODE = '22023';
    END IF;
    SELECT array_agg(DISTINCT id ORDER BY id) INTO ids FROM unnest(segments) id;
    IF cardinality(ids) <> cardinality(segments) OR array_position(ids, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'claim requires distinct non-null segment IDs' USING ERRCODE = '22023';
    END IF;

    SELECT * INTO stored FROM lakehouse.publication_claims WHERE operation_id = op;
    IF FOUND THEN
        IF (stored.authority_id, stored.table_uuid, stored.relid) IS DISTINCT FROM
           (authority, remote_table, source_rel) OR ids IS DISTINCT FROM
           (SELECT array_agg(seg_id ORDER BY seg_id) FROM lakehouse.publication_members
            WHERE operation_id = op) THEN
            RAISE EXCEPTION 'operation ID already identifies a different publication'
                USING ERRCODE = '22023';
        END IF;
        IF stored.capture_binding_id IS DISTINCT FROM binding THEN
            RAISE EXCEPTION 'publication claim has different admission provenance'
                USING ERRCODE = '55000';
        END IF;
        RETURN stored.input_digest;
    END IF;
    IF cardinality(segments) > most THEN
        RAISE EXCEPTION 'claim requires a binding and 1 to % segment IDs', most
            USING ERRCODE = '22023';
    END IF;

    -- Capture sealed each payload. Only IDs, counts and hashes are read
    -- under the claim locks, at most 1024 fixed 44-byte digest inputs.
    SELECT count(*), sha256(string_agg(int8send(seg_id) || int4send(row_count) ||
                                       payload_digest, ''::bytea ORDER BY seg_id))
      INTO n, digest
      FROM (SELECT seg_id, row_count, payload_digest FROM lakehouse.lakehouse_delta_segments
            WHERE seg_id = ANY(ids) AND relid = source_rel AND authority_id = authority
              AND table_uuid = remote_table AND NOT published
              AND (binding IS NULL OR capture_binding_id = binding)
            ORDER BY seg_id FOR SHARE) AS eligible;
    IF n <> cardinality(ids) THEN
        RAISE EXCEPTION 'claim does not match the exact pending bound segments'
            USING ERRCODE = '55000';
    END IF;

    INSERT INTO lakehouse.publication_claims
        (operation_id, authority_id, table_uuid, relid, input_digest, capture_binding_id)
    VALUES (op, authority, remote_table, source_rel, digest, binding)
    ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication operation or target already reserved'
            USING ERRCODE = '40001';
    END IF;
    INSERT INTO lakehouse.publication_members (seg_id, operation_id) SELECT id, op FROM unnest(ids) id;
    RETURN digest;
END $$;

ALTER TABLE lakehouse.publication_claims ADD COLUMN refused_snapshot_id bigint;
COMMENT ON COLUMN lakehouse.publication_claims.refused_snapshot_id
IS 'The carrier on main that refused this operation''s send; the operation is held until lakehouse.release_publication_refusal';

CREATE OR REPLACE FUNCTION lakehouse.claim_managed_publication(op uuid, segments bigint[])
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    bindings uuid[];
    found_count integer;
    source lakehouse.managed_capture_bindings%ROWTYPE;
    digest bytea;
BEGIN
    -- The cap binds a new claim: re-claiming an operation with its own
    -- members is the scheduler's retry, whatever their number.
    IF op IS NULL OR segments IS NULL OR cardinality(segments) < 1
       OR array_ndims(segments) <> 1
       OR (cardinality(segments) > 256 AND NOT EXISTS (
           SELECT FROM lakehouse.publication_claims c WHERE c.operation_id = op)) THEN
        RAISE EXCEPTION 'claim requires an operation and 1 to 256 segment IDs'
            USING ERRCODE = '22023';
    END IF;
    IF array_position(segments, NULL) IS NOT NULL OR
       (SELECT count(DISTINCT id) FROM unnest(segments) id) <> cardinality(segments) THEN
        RAISE EXCEPTION 'claim requires distinct non-null segment IDs' USING ERRCODE = '22023';
    END IF;
    SELECT array_agg(DISTINCT capture_binding_id), count(*) INTO bindings, found_count
    FROM lakehouse.lakehouse_delta_segments WHERE seg_id = ANY(segments);
    IF found_count <> cardinality(segments) OR cardinality(bindings) <> 1 OR bindings[1] IS NULL THEN
        RAISE EXCEPTION 'publication requires exact members from one capture binding'
            USING ERRCODE = '55000';
    END IF;
    SELECT * INTO STRICT source FROM lakehouse.managed_capture_bindings WHERE binding_id = bindings[1];

    -- Stamp the new claim in its original INSERT. An old operation ID may
    -- identify an earlier unbound claim even when every member now has a binding.
    digest := lakehouse.claim_publication_inputs(op, source.authority_id, source.table_uuid,
                                                source.relid, segments, source.binding_id);
    PERFORM lakehouse.lock_publication_send_grant(source.binding_id, source.relid);
    RETURN digest;
END $$;

-- The send scope names the ledger, so the dispatcher stamps every member,
-- and refuses an operation a carrier refusal holds.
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
    IF claim.refused_snapshot_id IS NOT NULL THEN
        RAISE EXCEPTION 'managed publication is held: snapshot % on main refused it',
                        claim.refused_snapshot_id
            USING ERRCODE = '55000',
                  HINT = 'The operator decides; lakehouse.release_publication_refusal releases it.';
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
        -- Text, not a JSON number: the dispatcher reads the identity
        -- verbatim. NULL for a claim of more than 256 members, which is then
        -- sent unstamped.
        'ledger_id', lakehouse.publication_stamp_ledger(op),
        'observation', jsonb_build_object(
            'mode', 'send', 'operation_id', op, 'binding_id', claim.capture_binding_id, 'owner_generation', generation)),
        approval.approved_target, claim.relid, approval.mapping_id, approval.umserver, approval.expiry,
        claim.input_digest;
END $$;

-- The dispatcher calls this, in its own transaction, before it raises a
-- carrier refusal. It acts only for the role a native send grant names for
-- the claim's binding, for the operation's owning generation, and only
-- before any attempt: a refusal is judged before the first attempt and
-- never after one. For any other caller it returns false. It is executable
-- by PUBLIC on purpose: it can only hold an operation, and a deployment
-- that missed a new grant would otherwise turn every carrier refusal into
-- a permission error that records nothing.
CREATE FUNCTION lakehouse.record_publication_refusal(op uuid, generation bigint, snapshot bigint)
RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    locked boolean := false;
BEGIN
    -- The hold is durable, whatever the dispatcher's role sets, before the
    -- dispatcher reports the refusal.
    SET LOCAL synchronous_commit TO local;
    LOOP
        -- The first read takes no lock, so a caller the send grant does not
        -- name cannot hold the claim's row. An entitled caller locks it and
        -- reads again what the record depends on.
        IF locked THEN
            SELECT c.* INTO claim FROM lakehouse.publication_claims c
            WHERE c.operation_id = op FOR UPDATE;
        ELSE
            SELECT c.* INTO claim FROM lakehouse.publication_claims c
            WHERE c.operation_id = op;
        END IF;
        EXIT WHEN NOT FOUND OR claim.capture_binding_id IS NULL
           OR claim.owner_generation IS DISTINCT FROM generation
           OR claim.verified_snapshot_id IS NOT NULL
           OR EXISTS (SELECT FROM lakehouse.publication_attempts a WHERE a.operation_id = op)
           OR NOT EXISTS (
               SELECT FROM lakehouse.publication_native_send_grants g
               JOIN pg_catalog.pg_roles r ON r.oid = g.worker_role
               WHERE g.binding_id = claim.capture_binding_id AND r.rolname = session_user
                 AND g.expires_at > clock_timestamp());
        IF locked THEN
            UPDATE lakehouse.publication_claims SET refused_snapshot_id = snapshot
            WHERE operation_id = op AND refused_snapshot_id IS NULL;
            RETURN true;
        END IF;
        locked := true;
    END LOOP;
    RETURN false;
END $$;

-- The operator's decision: release a held operation so the next dispatch
-- judges main again. Returns the snapshot that held it, or NULL when the
-- operation was not held.
CREATE FUNCTION lakehouse.release_publication_refusal(op uuid)
RETURNS bigint LANGUAGE plpgsql VOLATILE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    held bigint;
BEGIN
    SELECT refused_snapshot_id INTO held FROM lakehouse.publication_claims
    WHERE operation_id = op AND refused_snapshot_id IS NOT NULL
    FOR UPDATE;
    UPDATE lakehouse.publication_claims SET refused_snapshot_id = NULL
    WHERE operation_id = op AND refused_snapshot_id IS NOT NULL;
    RETURN held;
END $$;
REVOKE ALL ON FUNCTION lakehouse.release_publication_refusal(uuid) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.release_publication_refusal(uuid)
IS 'Release an operation a carrier refusal holds; the next dispatch judges main again';

-- No attempt on a held claim. The send scope refuses a dispatch of one, but
-- a body prepared before the hold could still be authorized on its own.
CREATE OR REPLACE PROCEDURE lakehouse.authorize_publication_send(
    IN op uuid, IN generation bigint, IN input_hash bytea, IN parent bigint,
    IN proposed bigint, IN proposal_hash bytea, IN body bytea, OUT intent_xid xid)
LANGUAGE plpgsql AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
BEGIN
    -- An attached SET clause prohibits transaction control in a procedure.
    SET LOCAL search_path TO pg_catalog, pg_temp;
    SET LOCAL synchronous_commit TO local;
    IF NOT current_setting('fsync')::boolean THEN
        RAISE EXCEPTION 'publication send requires fsync' USING ERRCODE = '55000';
    END IF;

    SELECT * INTO claim FROM lakehouse.publication_claims WHERE operation_id = op FOR UPDATE;
    IF NOT FOUND OR generation IS DISTINCT FROM claim.owner_generation OR generation = 0 THEN
        RAISE EXCEPTION 'stale publication owner generation' USING ERRCODE = '40001';
    END IF;
    IF input_hash IS DISTINCT FROM claim.input_digest OR proposed IS NULL OR proposed <= 0
        OR (parent IS NOT NULL AND (parent <= 0 OR parent = proposed))
        OR proposal_hash IS NULL OR octet_length(proposal_hash) <> 32 THEN
        RAISE EXCEPTION 'publication proposal does not match the claim or has an invalid identity'
            USING ERRCODE = '22023';
    END IF;
    IF claim.verified_snapshot_id IS NOT NULL OR
        EXISTS (SELECT FROM lakehouse.publication_attempts WHERE operation_id = op) THEN
        RAISE EXCEPTION 'publication already has a send intent'
            USING ERRCODE = '55000';
    END IF;
    IF claim.refused_snapshot_id IS NOT NULL THEN
        RAISE EXCEPTION 'managed publication is held: snapshot % on main refused it',
                        claim.refused_snapshot_id
            USING ERRCODE = '55000',
                  HINT = 'The operator decides; lakehouse.release_publication_refusal releases it.';
    END IF;

    IF body IS NULL OR octet_length(body) NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'publication proposal must contain 1 to 65536 request bytes'
            USING ERRCODE = '22023';
    END IF;
    IF sha256(body) <> proposal_hash THEN
        RAISE EXCEPTION 'publication proposal bytes do not match the supplied digest'
            USING ERRCODE = '22023';
    END IF;

    -- The descriptor check holds the binding and grant locks to this COMMIT.
    PERFORM lakehouse.get_publication_send_binding(op, generation);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication send admission is missing' USING ERRCODE = '55000';
    END IF;
    INSERT INTO lakehouse.publication_attempts
        (operation_id, owner_generation, expected_parent, proposed_snapshot_id, proposal_digest,
         proposal_body, capture_binding_id)
    VALUES (op, generation, parent, proposed, proposal_hash, body, claim.capture_binding_id);
    intent_xid := pg_current_xact_id()::xid;
    COMMIT;
END $$;

-- Discovery reports a held refusal as 'hold', so a scheduler that polls it
-- never dispatches the operation again on its own.
CREATE OR REPLACE FUNCTION lakehouse.discover_managed_publication_claims(after_operation uuid, page_size integer)
RETURNS TABLE(operation_id uuid, owner_generation bigint, binding_id uuid, mode text)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF page_size IS NULL OR page_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'publication discovery requires a page size between 1 and 1024'
            USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH claim_page AS MATERIALIZED (
        SELECT c.operation_id, c.owner_generation, c.capture_binding_id, c.relid,
               c.refused_snapshot_id
        FROM lakehouse.publication_claims c
        WHERE c.verified_snapshot_id IS NULL AND c.capture_binding_id IS NOT NULL
          AND c.operation_id >= COALESCE(after_operation, '00000000-0000-0000-0000-000000000000'::uuid)
          AND c.operation_id IS DISTINCT FROM after_operation
        ORDER BY c.operation_id
        LIMIT page_size
    )
    SELECT c.operation_id, c.owner_generation, c.capture_binding_id,
           CASE WHEN a.operation_id IS NOT NULL THEN
                   CASE WHEN a.capture_binding_id = c.capture_binding_id AND a.body_retained
                        THEN 'lookup' ELSE 'hold' END
                WHEN c.refused_snapshot_id IS NOT NULL THEN 'hold'
                WHEN EXISTS (
                    SELECT FROM lakehouse.managed_capture_state s
                    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.active_binding_id
                    JOIN lakehouse.publication_send_grants g ON g.capture_binding_id = b.binding_id
                    WHERE s.relid = c.relid AND b.relid = c.relid
                      AND b.binding_id = c.capture_binding_id
                      AND (s.incarnation_id, s.generation) = (b.incarnation_id, b.generation)
                      AND NOT g.revoked
                ) THEN 'send'
                ELSE 'hold'
           END
    FROM claim_page c
    LEFT JOIN LATERAL (
        SELECT a.operation_id, a.capture_binding_id, a.proposal_body IS NOT NULL AS body_retained
        FROM lakehouse.publication_attempts a
        WHERE a.operation_id = c.operation_id
        LIMIT 1
    ) a ON true
    ORDER BY c.operation_id;
END $$;
