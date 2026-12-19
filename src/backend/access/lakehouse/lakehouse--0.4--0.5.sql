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
-- below it, and naming the head is the decision to serve them again.
--
-- One transaction, with the table locked exclusively so nothing captures or
-- publishes meanwhile:
--   * every bound row of the table is published, and no publication of any
--     of its bindings is open (a claim unverified, an attempt pending, a
--     refusal held);
--   * the old lineage is revoked and retired;
--   * the table is enrolled again as a new lineage at its first generation,
--     with the old binding's destination, and anchored at the attested head;
--   * what the operator already decided for the table is carried: each
--     unrevoked, unexpired read grant, and the send grant if it was not
--     revoked. Native send approvals carry credentials and expiry and are
--     not carried: the operator approves them again.
--
-- The function runs as its owner, as enroll_managed_capture_with_anchor does.
-- Under the caller's privileges an operator who is neither a superuser nor
-- the extension's owner would need, besides EXECUTE, the right to update
-- the staged table, which LOCK TABLE requires; a privilege on each ledger
-- table and function the body uses; and the right to read pg_user_mapping,
-- a system catalog, for each reader grant carried. EXECUTE is the whole
-- grant: the function is revoked from PUBLIC, and a deployment grants it to
-- its operator's role.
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
    send_carried boolean := false;
BEGIN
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
    -- revoked: a grant that stands now is carried.
    SELECT * INTO send FROM lakehouse.publication_send_grants
    WHERE capture_binding_id = old.binding_id AND NOT revoked;

    -- Retire the old lineage. Nothing captures or publishes for it from here:
    -- its binding is revoked, and its send grant with it. A retired lineage
    -- can never be enrolled again; only the same one, generation after
    -- generation, could have been.
    IF EXISTS (SELECT FROM lakehouse.publication_send_grants g
               WHERE g.capture_binding_id = old.binding_id AND NOT g.revoked) THEN
        PERFORM lakehouse.revoke_publication_send(old.binding_id);
    END IF;
    PERFORM lakehouse.revoke_managed_capture(target, old.binding_id, state.generation);
    UPDATE lakehouse.managed_capture_state s
       SET incarnation_id = NULL, generation = 0, active_binding_id = NULL
     WHERE s.relid = target;

    -- Enrol the table again as a new lineage at its first generation.
    PERFORM lakehouse.enroll_managed_capture(
        target, old.target_identity, server.name, incarnation_id, binding_id, 1,
        old.authority_id, old.table_uuid, old.storage_root, old.schema_id, old.spec_id);
    INSERT INTO lakehouse.managed_read_anchors (binding_id, snapshot_id)
    VALUES (binding_id, expected_head);

    -- Carry the operator's standing decisions for this table.
    FOR reader IN
        SELECT g.* FROM lakehouse.managed_read_grants g
        WHERE g.binding_id = old.binding_id AND NOT g.revoked
          AND g.expires_at > clock_timestamp()
        ORDER BY g.reader_role
    LOOP
        PERFORM lakehouse.grant_managed_read(
            binding_id, reader.reader_role::regrole, reader.mapping_id,
            reader.catalog_prefix, reader.s3_region, reader.expires_at - clock_timestamp());
        carried := carried + 1;
    END LOOP;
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
        'send_grant_carried', send_carried,
        'native_approvals_to_repeat', (
            SELECT count(*) FROM lakehouse.publication_native_send_grants g
            WHERE g.binding_id = old.binding_id AND g.expires_at > clock_timestamp()
        )
    );
END $$;

REVOKE ALL ON FUNCTION lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)
IS 'Enrol a drained table again as a new lineage anchored at the attested lake head, carrying its read grants and its send grant';
