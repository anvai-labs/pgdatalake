-- From 0.4 to 0.5 (2026-12-19): a table whose reads stopped below a carrier a
-- lost tail left can be enrolled again, so its reads start from the lake's
-- head.
--
-- 04b, "A lost tail on a bound table", stage 4. Stages 1 to 3 make sends
-- safe; they cannot move reads. A pin is certified only through a local
-- attempt, so a carrier with none ends the read chain and everything
-- published since is served from a bounded local overlay. Re-enrolment
-- starts a new lineage at the lake's head: the old lineage, its rows, its
-- anchor and its claim history stay where they are, and the new lineage
-- owns no older row, so nothing is copied, rebound or deleted.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.5'" to load this file. \quit

-- The operator attests the lake's head, as enroll_managed_capture_with_anchor
-- trusts an attested anchor: the rows a restore undid are in the lake at or
-- below it, and naming the head is the decision to serve them again. The
-- head is main's, read after the drain.
--
-- One transaction, with the table locked exclusively so nothing captures or
-- publishes meanwhile:
--   * every bound row of the table is published, and no publication of any
--     of its bindings is open (a claim unverified, an attempt pending, a
--     refusal held);
--   * the attested head is not one this ledger published above: the
--     procedure reads no catalog, but it knows its own attempts and its
--     record of what it verified, and a head below a publication leaves
--     that publication's rows in neither the lake at the anchor nor the
--     overlay;
--   * the old lineage is retired with its send grant;
--   * the table is enrolled again as a new lineage at its first generation,
--     with the old binding's destination, and anchored at the attested head;
--   * what the operator already decided for the table is carried: each
--     unrevoked, unexpired read grant, each unexpired lookup grant, and the
--     send grant if it was not revoked. A read grant that can no longer be
--     given, because its role or mapping is gone, is reported in the receipt
--     instead of stopping the table. Native send approvals carry
--     credentials and expiry and are not carried: the operator approves
--     them again.
--
-- The procedure runs under a fixed search_path, as enrolment does. Unlike
-- enrolment it runs as its owner: under the caller's privileges an operator
-- who is neither a superuser nor the extension's owner would need, besides
-- EXECUTE, the right to update the staged table, which LOCK TABLE requires;
-- a privilege on each ledger table and function the body uses; and the
-- right to read pg_user_mapping, a system catalog, for each reader grant
-- carried. So an operator's role needs USAGE on the schema and EXECUTE,
-- and nothing else. The function is revoked from PUBLIC, and a deployment
-- grants it to its operator's role.
CREATE FUNCTION lakehouse.reenrol_managed_capture(
    target regclass, incarnation_id uuid, binding_id uuid, expected_head bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    state lakehouse.managed_capture_state%ROWTYPE;
    old lakehouse.managed_capture_bindings%ROWTYPE;
    server record;
    reader record;
    send record;
    carried integer := 0;
    lookups integer := 0;
    send_carried boolean := false;
    above bigint;
    not_carried jsonb := '[]'::jsonb;
BEGIN
    -- Durable, whatever the operator's role sets, like every ledger record.
    SET LOCAL synchronous_commit TO local;
    -- Enrollment serializes against capture and verifies READ COMMITTED.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'managed capture transitions require READ COMMITTED'
            USING ERRCODE = '25001';
    END IF;
    IF expected_head IS NULL OR expected_head <= 0 THEN
        RAISE EXCEPTION 're-enrollment requires the lake head the operator attests'
            USING ERRCODE = '22023';
    END IF;
    IF incarnation_id IS NULL OR binding_id IS NULL
       OR incarnation_id = binding_id
       OR EXISTS (SELECT FROM lakehouse.managed_capture_bindings b
                  WHERE b.binding_id = reenrol_managed_capture.binding_id
                    OR b.incarnation_id = reenrol_managed_capture.incarnation_id) THEN
        RAISE EXCEPTION 're-enrollment requires a new lineage and a new binding'
            USING ERRCODE = '22023';
    END IF;

    PERFORM lakehouse.capture_lock_managed_table(target);
    SELECT * INTO state FROM lakehouse.managed_capture_state WHERE relid = target;
    IF NOT FOUND OR state.active_binding_id IS NULL OR state.incarnation_id IS NULL THEN
        RAISE EXCEPTION 'managed capture has no active binding to re-enrol'
            USING ERRCODE = '55000';
    END IF;
    SELECT * INTO STRICT old FROM lakehouse.managed_capture_bindings b
    WHERE b.binding_id = state.active_binding_id AND b.relid = target;

    -- The drain: nothing this ledger still holds may be unpublished, and no
    -- publication of this table may be open.
    IF EXISTS (
        SELECT FROM lakehouse.lakehouse_delta_segments s
        WHERE s.relid = target AND s.capture_binding_id IS NOT NULL AND NOT s.published
    ) THEN
        RAISE EXCEPTION 're-enrollment requires every bound row of the table to be published'
            USING ERRCODE = '55000';
    END IF;
    IF EXISTS (
        SELECT FROM lakehouse.publication_claims c
        JOIN lakehouse.managed_capture_bindings b ON b.binding_id = c.capture_binding_id
        WHERE b.relid = target AND c.verified_snapshot_id IS NULL
    ) THEN
        RAISE EXCEPTION 're-enrollment requires no open publication for the table'
            USING ERRCODE = '55000';
    END IF;

    -- The attested head must be main's. This ledger reads no catalog, but
    -- it knows what it published: a snapshot that a publication of this
    -- table was built on is below that publication, and anchored there the
    -- rows above it would be served by neither the lake nor the overlay.
    -- A head the ledger cannot place it takes as attested.
    SELECT a.proposed_snapshot_id INTO above
      FROM lakehouse.publication_attempts a
      JOIN lakehouse.publication_claims c ON c.operation_id = a.operation_id
      JOIN lakehouse.managed_capture_bindings b ON b.binding_id = c.capture_binding_id
     WHERE b.relid = target AND a.expected_parent = expected_head
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 're-enrollment requires main''s current head: this ledger published snapshot % above the attested snapshot %',
            above, expected_head
            USING ERRCODE = '55000';
    END IF;
    -- And one the ledger's own record shows was followed by a publication it
    -- verified for the table, in any lineage: the attested snapshot is one
    -- it verified, and one later on main is verified too. A proposal that
    -- names no sequence number cannot be ordered and is not compared.
    IF EXISTS (
        SELECT FROM lakehouse.publication_verified_recency attested
        JOIN lakehouse.publication_claims done
          ON done.operation_id = attested.operation_id
         AND done.verified_snapshot_id = attested.snapshot_id
        JOIN lakehouse.publication_verified_recency newer
          ON newer.authority_id = attested.authority_id
         AND newer.table_uuid = attested.table_uuid
         AND newer.sequence_number > attested.sequence_number
        JOIN lakehouse.publication_claims done_newer
          ON done_newer.operation_id = newer.operation_id
         AND done_newer.verified_snapshot_id = newer.snapshot_id
        WHERE attested.snapshot_id = expected_head
          AND attested.table_uuid = old.table_uuid
          AND attested.authority_id = old.authority_id
    ) THEN
        RAISE EXCEPTION 're-enrollment requires main''s current head: this ledger verified a publication of the table after the attested snapshot %',
            expected_head
            USING ERRCODE = '55000';
    END IF;

    -- The new binding keeps the old binding's destination. The server is
    -- taken from the old binding, never from the caller, so the table cannot
    -- be re-enrolled somewhere else by mistake.
    SELECT s.srvname::text AS name INTO server FROM pg_catalog.pg_foreign_server s
    WHERE s.oid = old.server_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 're-enrollment requires the table''s publication server to exist'
            USING ERRCODE = '55000';
    END IF;

    -- What the operator already decided, read before the old lineage is
    -- retired: a grant that stands now is carried.
    SELECT * INTO send FROM lakehouse.publication_send_grants
    WHERE capture_binding_id = old.binding_id AND NOT revoked;

    -- Retire the old lineage. Nothing captures or publishes for it from
    -- here: its binding is no longer active, and its send grant with it. The
    -- table lock keeps the state row as read above, so the row is set here.
    -- A retired lineage can never be enrolled again; only the same one,
    -- generation after generation, could have been.
    IF EXISTS (SELECT FROM lakehouse.publication_send_grants g
               WHERE g.capture_binding_id = old.binding_id AND NOT g.revoked) THEN
        PERFORM lakehouse.revoke_publication_send(old.binding_id);
    END IF;
    UPDATE lakehouse.managed_capture_state s
       SET incarnation_id = NULL, generation = 0, active_binding_id = NULL
     WHERE s.relid = target;

    -- Enrol the table again as a new lineage at its first generation.
    PERFORM lakehouse.enroll_managed_capture(
        target, old.target_identity, server.name, incarnation_id, binding_id, 1,
        old.authority_id, old.table_uuid, old.storage_root, old.schema_id, old.spec_id);
    INSERT INTO lakehouse.managed_read_anchors (binding_id, snapshot_id)
    VALUES (binding_id, expected_head);

    -- Carry the operator's standing decisions for this table. A read grant
    -- that can no longer be given, because its role or its mapping is gone,
    -- is named in the receipt: it does not stop the table being enrolled.
    FOR reader IN
        SELECT g.* FROM lakehouse.managed_read_grants g
        WHERE g.binding_id = old.binding_id AND NOT g.revoked
          AND g.expires_at > clock_timestamp()
        ORDER BY g.reader_role
    LOOP
        BEGIN
            PERFORM lakehouse.grant_managed_read(
                binding_id, reader.reader_role::regrole, reader.mapping_id,
                reader.catalog_prefix, reader.s3_region, reader.expires_at - clock_timestamp());
            carried := carried + 1;
        EXCEPTION
            WHEN insufficient_privilege OR invalid_parameter_value OR undefined_object THEN
                not_carried := not_carried || jsonb_build_object(
                    'reader_role', (SELECT r.rolname FROM pg_catalog.pg_roles r
                                     WHERE r.oid = reader.reader_role),
                    'reason', SQLERRM);
        END;
    END LOOP;
    -- A lookup approval is the table's, as a read grant is: without it a
    -- send of the new lineage that loses its catalog reply could not be
    -- confirmed. One that expired does not follow.
    INSERT INTO lakehouse.publication_lookup_grants (binding_id, worker_role, mapping_id, expires_at)
    -- The target's column names are in the query's scope: the new binding
    -- is named as the parameter it is.
    SELECT reenrol_managed_capture.binding_id, g.worker_role, g.mapping_id, g.expires_at
      FROM lakehouse.publication_lookup_grants g
     WHERE g.binding_id = old.binding_id AND g.expires_at > clock_timestamp()
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS lookups = ROW_COUNT;
    IF send.capture_binding_id IS NOT NULL THEN
        PERFORM lakehouse.grant_publication_send(binding_id, send.catalog_prefix, send.s3_region);
        send_carried := true;
    END IF;

    RETURN jsonb_build_object(
        'retired_binding', old.binding_id,
        'retired_incarnation', old.incarnation_id,
        'retired_generation', state.generation,
        'binding_id', binding_id,
        'incarnation_id', incarnation_id,
        'anchor', expected_head,
        'read_grants_carried', carried,
        'read_grants_not_carried', not_carried,
        'lookup_grants_carried', lookups,
        'send_grant_carried', send_carried,
        'native_approvals_to_repeat', (
            SELECT count(*) FROM lakehouse.publication_native_send_grants g
            WHERE g.binding_id = old.binding_id AND g.expires_at > clock_timestamp()
        )
    );
END $$;

REVOKE ALL ON FUNCTION lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)
IS 'Enrol a drained table again as a new lineage anchored at the attested lake head, carrying its read grants, its lookup grants and its send grant';
