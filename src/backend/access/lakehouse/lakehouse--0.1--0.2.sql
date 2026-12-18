-- From 0.1 to 0.2 (2026-12-18): a bound carrier that a lost WAL tail
-- orphaned is confirmed instead of being sent again, and a carrier this
-- ledger cannot attribute refuses the send.
--
-- 04b, "A lost tail on a bound table", stage 1. The dispatcher decides in
-- Rust, with the table metadata it has already loaded, from what this
-- ledger knows about main. A carrier that already holds the operation's
-- members is recorded through lakehouse.authorize_publication_send, as any
-- proposal is, and confirmed by the lookup role against the catalog; it is
-- never sent. Nothing here contacts the catalog.

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.2'" to load this file. \quit

-- The Iceberg sequence number of the snapshot a retained proposal adds, or
-- NULL when the body does not name it. Main's sequence numbers increase with
-- every commit, so they order the snapshots a lineage verified there by
-- recency; snapshot ids are random and do not.
CREATE FUNCTION lakehouse.proposal_sequence_number(body bytea, snapshot bigint)
RETURNS bigint
LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RETURN (SELECT (u.update #>> '{snapshot,sequence-number}')::bigint
              FROM jsonb_array_elements(convert_from(body, 'UTF8')::jsonb -> 'updates') AS u(update)
             WHERE u.update ->> 'action' = 'add-snapshot'
               AND (u.update #>> '{snapshot,snapshot-id}')::bigint = snapshot
             LIMIT 1);
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END $$;

-- One row per verified publication: which lineage verified which snapshot
-- of a remote table, and that snapshot's sequence number on main. Written
-- when a claim becomes verified, and here for every claim verified before
-- 0.2. A claim without a capture binding has the nil incarnation.
CREATE TABLE lakehouse.publication_verified_recency (
    operation_id    uuid PRIMARY KEY,
    authority_id    uuid NOT NULL,
    table_uuid      uuid NOT NULL,
    incarnation_id  uuid NOT NULL,
    snapshot_id     bigint NOT NULL CHECK (snapshot_id > 0),
    sequence_number bigint
) USING heap;

CREATE INDEX publication_verified_recent ON lakehouse.publication_verified_recency
    (authority_id, table_uuid, incarnation_id, sequence_number DESC NULLS LAST);

CREATE FUNCTION lakehouse.record_publication_verified_recency() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO lakehouse.publication_verified_recency AS r
    SELECT NEW.operation_id, NEW.authority_id, NEW.table_uuid,
           COALESCE(binding.incarnation_id, '00000000-0000-0000-0000-000000000000'::uuid),
           NEW.verified_snapshot_id,
           lakehouse.proposal_sequence_number(attempt.proposal_body, NEW.verified_snapshot_id)
      FROM lakehouse.publication_attempts attempt
      LEFT JOIN lakehouse.managed_capture_bindings binding
        ON binding.binding_id = attempt.capture_binding_id
     WHERE attempt.operation_id = NEW.operation_id
       AND attempt.proposed_snapshot_id = NEW.verified_snapshot_id
    ON CONFLICT (operation_id) DO UPDATE
       SET snapshot_id = EXCLUDED.snapshot_id, sequence_number = EXCLUDED.sequence_number;
    RETURN NULL;
END $$;

REVOKE ALL ON FUNCTION lakehouse.record_publication_verified_recency() FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.proposal_sequence_number(bytea, bigint) FROM PUBLIC;

CREATE TRIGGER publication_verified_recency
    AFTER UPDATE OF verified_snapshot_id ON lakehouse.publication_claims
    FOR EACH ROW
    WHEN (NEW.verified_snapshot_id IS NOT NULL
          AND NEW.verified_snapshot_id IS DISTINCT FROM OLD.verified_snapshot_id)
    EXECUTE FUNCTION lakehouse.record_publication_verified_recency();

INSERT INTO lakehouse.publication_verified_recency
SELECT claim.operation_id, claim.authority_id, claim.table_uuid,
       COALESCE(binding.incarnation_id, '00000000-0000-0000-0000-000000000000'::uuid),
       claim.verified_snapshot_id,
       lakehouse.proposal_sequence_number(attempt.proposal_body, claim.verified_snapshot_id)
  FROM lakehouse.publication_claims claim
  JOIN lakehouse.publication_attempts attempt
    ON attempt.operation_id = claim.operation_id
   AND attempt.proposed_snapshot_id = claim.verified_snapshot_id
  LEFT JOIN lakehouse.managed_capture_bindings binding
    ON binding.binding_id = attempt.capture_binding_id;

-- What this ledger knows about main for one operation's remote table: the
-- enrollment anchor of the claim's lineage, and the 512 most recent
-- snapshots, by sequence number on main, whose attempts this lineage
-- verified there. Another lineage's publications on the same table are not
-- its knowledge. A dispatcher walks main's ancestry from the head and stops
-- at the first of them. A claim without a capture binding has no anchor and
-- knows the publications of its remote table that had none. A verified
-- snapshot whose proposal names no sequence number ranks last. A recency
-- row counts only while its claim is still verified at that snapshot.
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
           COALESCE((SELECT array_agg(recent.snapshot_id ORDER BY recent.rank)
                       FROM (SELECT r.snapshot_id,
                                    row_number() OVER (ORDER BY r.sequence_number DESC NULLS LAST) AS rank
                               FROM lakehouse.publication_verified_recency r
                               JOIN lakehouse.publication_claims done
                                 ON done.operation_id = r.operation_id
                                AND done.verified_snapshot_id = r.snapshot_id
                              WHERE r.authority_id = claim.authority_id
                                AND r.table_uuid = claim.table_uuid
                                AND r.incarnation_id = COALESCE(claim.incarnation_id,
                                        '00000000-0000-0000-0000-000000000000'::uuid)
                              ORDER BY r.sequence_number DESC NULLS LAST
                              LIMIT 512) recent), '{}'::bigint[])
      FROM claim
$$;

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
