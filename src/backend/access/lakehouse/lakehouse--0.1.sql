-- lakehouse extension, version 0.1: the install script.
--
-- Pre-release, every experimental version (1.0 through 1.48) collapsed into
-- one script (2026-12-17). The statements below are the chain a fresh
-- install of 1.48 ran -- lakehouse--1.3.sql, then each upgrade script from
-- 1.3--1.4 to 1.47--1.48 -- in that order, with only each file's psql guard
-- removed, so 0.1 creates exactly the objects 1.48 did. The section headers
-- name the version each part came from; the specifications cite those
-- versions as history. Later changes go in lakehouse--0.1--0.2.sql and on.

\echo Use "CREATE EXTENSION lakehouse" to load this file. \quit

-- ===========================================================================
-- from lakehouse--1.3.sql (version 1.3)
-- ===========================================================================
/* Format-generic lakehouse storage engine support, v1.2 (M0 stub surface).
 *
 * specs/lakehouse/RULES.md section 4: lakehouse-visible functions live in the
 * `lakehouse` schema. The full SQL surface (catalog management, time travel,
 * maintenance) grows this file / adds versioned scripts from M1 on.
 */

CREATE SCHEMA IF NOT EXISTS lakehouse;

CREATE FUNCTION lakehouse.version() RETURNS text
AS 'MODULE_PATHNAME', 'pg_lakehouse_version'
LANGUAGE C STABLE PARALLEL SAFE;

-- M1 slice 9: scan planning over a REST-catalog table (FFI-backed SRF).
-- SECURITY (13-review blocker #6): scan_files takes a caller-chosen
-- endpoint and credentials -- an arbitrary-egress primitive -- so EXECUTE
-- is revoked from PUBLIC; superusers grant it explicitly.
CREATE FUNCTION lakehouse.scan_files(
    endpoint      text,
    warehouse     text,
    token         text,
    namespace     text,
    table_name    text,
    s3_endpoint   text default null,
    s3_access_key text default null,
    s3_secret_key text default null)
RETURNS TABLE(file_path text, record_count bigint)
AS 'MODULE_PATHNAME', 'pg_lakehouse_scan_files'
LANGUAGE C VOLATILE STRICT;

REVOKE EXECUTE ON FUNCTION lakehouse.scan_files(text, text, text, text, text,
                                                text, text, text) FROM PUBLIC;

-- Option validator (13-review blocker #6, doc 09 authority model): each
-- option has exactly one legal home -- transport on SERVERS, secrets on
-- USER MAPPINGS, relation identity/pin on FOREIGN TABLES. Unknown and
-- misplaced options are rejected at DDL (and again on use, so legacy
-- pre-validator definitions cannot silently use unmapped credentials).
CREATE FUNCTION lakehouse.lakehouse_fdw_validator(text[], oid)
RETURNS void
AS 'MODULE_PATHNAME', 'lakehouse_fdw_validator'
LANGUAGE C STRICT;

-- M1 slice 11: the foreign-data wrapper handler (doc 01 D1: external
-- tables attach via the FDW and appear as ordinary pg_class rows).
CREATE FUNCTION lakehouse.lakehouse_fdw_handler()
RETURNS fdw_handler
AS 'MODULE_PATHNAME', 'lakehouse_fdw_handler'
LANGUAGE C;

-- the canonical wrapper: ships WITH the validator
CREATE FOREIGN DATA WRAPPER lakehouse_fdw
    HANDLER lakehouse.lakehouse_fdw_handler
    VALIDATOR lakehouse.lakehouse_fdw_validator;

-- M2 slice 26: the `USING lakehouse` TABLE access method (doc 01 D2,
-- doc 02 section 3). Runtime CREATE ACCESS METHOD -- no bootstrap-catalog edits.
CREATE FUNCTION lakehouse.lakehouse_tableam_handler(internal)
RETURNS table_am_handler
AS 'MODULE_PATHNAME', 'lakehouse_tableam_handler'
LANGUAGE C;

-- Managed-table identity rows (doc 07 section 2's pg_lakehouse_table). One row
-- per managed relation: relid is the ordinary pg_class oid, so one
-- catalog, one visibility (00-goals #3).
-- SECURITY (doc 09, 13-review blocker #6): NO credential values here or
-- in WITH-options -- pg_class.reloptions and this table are dumpable.
-- Endpoint/warehouse/s3-endpoint live on a lakehouse FOREIGN SERVER;
-- credentials (token, s3 keys) live in USER MAPPINGS for that server
-- (the postgres_fdw authority model: per-user, ACL-controlled, one
-- place to rotate).
CREATE TABLE lakehouse.managed_tables (
    relid        oid PRIMARY KEY,
    identity     text NOT NULL,          -- iceberg 'namespace.table'
    serverid     oid NOT NULL,           -- FDW server: endpoint + mappings
    snapshot_id  text                    -- time-travel pin (slice 18)
) USING heap;

CREATE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    srv oid;
BEGIN
    SELECT s.oid INTO srv FROM pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
END $$;

-- Managed-table hygiene: DROP TABLE removes the identity row (table AMs
-- get no drop hook, so a sql_drop event trigger does the GC).
CREATE FUNCTION lakehouse.managed_tables_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, lakehouse AS $$
BEGIN
    DELETE FROM lakehouse.managed_tables
    WHERE relid IN (
        SELECT objid::oid FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
END $$;

CREATE EVENT TRIGGER lakehouse_drop_gc ON sql_drop
    EXECUTE FUNCTION lakehouse.managed_tables_drop_gc();

CREATE ACCESS METHOD lakehouse TYPE TABLE HANDLER lakehouse.lakehouse_tableam_handler;

-- Managed CREATE (slice 27c): create the remote Iceberg table for an
-- attached managed relation, schema taken from the relation's own
-- tupdesc. Flow: CREATE TABLE ... USING lakehouse -> attach_table ->
-- create_remote -> INSERT.
CREATE FUNCTION lakehouse.create_remote(target regclass)
RETURNS text
AS 'MODULE_PATHNAME', 'lakehouse_create_remote'
LANGUAGE C VOLATILE;

-- SECURITY (13-review blocker #6): create_remote issues external DDL --
-- remote creation requires owner or delegated management authority
-- (checked in the C entry), so EXECUTE is not PUBLIC by default.
REVOKE EXECUTE ON FUNCTION lakehouse.create_remote(regclass) FROM PUBLIC;


-- P3 (spec 15 section 7.2, D1-rev): the staged-delta store IS a Postgres
-- table -- durability, crash recovery, replication and basebackup are
-- inherited from the heap/WAL machinery; the publish ledger is the
-- row's own columns (published / published_snapshot_id). Payload is a
-- typed batch (the accumulator representation, never re-encoded).
CREATE TABLE lakehouse.lakehouse_delta_segments (
    seg_id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    relid                  oid NOT NULL,
    payload                bytea NOT NULL,
    row_count              integer,
    tombstones             jsonb,
    staged_at              timestamptz NOT NULL DEFAULT now(),
    published              boolean NOT NULL DEFAULT false,
    published_snapshot_id  bigint
) USING heap;
CREATE INDEX lakehouse_delta_unpublished_idx
    ON lakehouse.lakehouse_delta_segments (relid, staged_at)
    WHERE NOT published;
REVOKE ALL ON lakehouse.lakehouse_delta_segments FROM PUBLIC;

-- P4 (spec 15 section 4): publisher entry point -- emit ALL unpublished delta
-- segments of a managed table as files in ONE append snapshot, then
-- flip each segment's ledger columns. Callable by the owner; the
-- bgworker wraps this (slice P4b).
CREATE FUNCTION lakehouse.publish_staged(target regclass)
RETURNS integer
AS 'MODULE_PATHNAME', 'pg_lakehouse_publish_staged'
LANGUAGE C VOLATILE;

-- P4c: start the publisher worker from a normal backend (no preload
-- needed); no-op when one is already running.
CREATE FUNCTION lakehouse.start_publisher() RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_lakehouse_start_publisher'
LANGUAGE C VOLATILE;

-- execution-time COUNT for managed tables (spec 16): VOLATILE so every
-- execution re-resolves permissions, RLS and the snapshot; INVOKER rights
CREATE OR REPLACE FUNCTION lakehouse.managed_count(relid oid)
    RETURNS bigint
    LANGUAGE c VOLATILE STRICT
AS 'MODULE_PATHNAME', 'lakehouse_managed_count';

-- ===========================================================================
-- from lakehouse--1.3--1.4.sql (version 1.4)
-- ===========================================================================
-- NULL binding identifies the original publisher's rows, including all rows
-- already present at upgrade. Only a verified capture may set the pair.
-- The first bound profile supports append on main.
ALTER TABLE lakehouse.lakehouse_delta_segments
    ADD COLUMN authority_id uuid,
    ADD COLUMN table_uuid uuid,
    ADD COLUMN payload_digest bytea,
    ADD CHECK ((authority_id IS NULL) = (table_uuid IS NULL)) NOT VALID,
    ADD CHECK (authority_id IS NULL OR
               (row_count IS NOT NULL AND row_count > 0 AND tombstones IS NULL
                AND payload_digest IS NOT NULL AND octet_length(payload_digest) = 32)) NOT VALID;

-- A pending legacy segment can already have a remote effect. Never promote
-- it in place. The hash in a receipt must continue to describe its inputs.
CREATE FUNCTION lakehouse.seal_publication_input() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.payload_digest := sha256(NEW.payload);
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'bound publication inputs are immutable'
        USING ERRCODE = '55000';
END $$;
CREATE TRIGGER seal_publication_input
    BEFORE INSERT ON lakehouse.lakehouse_delta_segments
    FOR EACH ROW WHEN (NEW.authority_id IS NOT NULL)
    EXECUTE FUNCTION lakehouse.seal_publication_input();
CREATE TRIGGER guard_publication_input
    BEFORE UPDATE OF seg_id, relid, payload, row_count, tombstones, authority_id, table_uuid, payload_digest
    ON lakehouse.lakehouse_delta_segments
    FOR EACH ROW WHEN (OLD.authority_id IS NOT NULL OR NEW.authority_id IS NOT NULL)
    EXECUTE FUNCTION lakehouse.seal_publication_input();

CREATE TABLE lakehouse.publication_claims (
    operation_id         uuid PRIMARY KEY,
    authority_id         uuid NOT NULL,
    table_uuid           uuid NOT NULL,
    relid                oid NOT NULL,
    input_digest         bytea NOT NULL CHECK (octet_length(input_digest) = 32),
    verified_snapshot_id bigint
) USING heap;
CREATE UNIQUE INDEX publication_open_target ON lakehouse.publication_claims
    (authority_id, table_uuid) WHERE verified_snapshot_id IS NULL;

CREATE TABLE lakehouse.publication_members (
    seg_id       bigint PRIMARY KEY REFERENCES lakehouse.lakehouse_delta_segments,
    operation_id uuid NOT NULL REFERENCES lakehouse.publication_claims
) USING heap;
CREATE INDEX publication_members_by_operation ON lakehouse.publication_members (operation_id, seg_id);
REVOKE ALL ON lakehouse.publication_claims, lakehouse.publication_members FROM PUBLIC;

-- Private ledger adapter. The caller supplies an operation ID before trying
-- the short local transaction, so a lost PG acknowledgment is recoverable.
CREATE FUNCTION lakehouse.claim_publication(op uuid, authority uuid, remote_table uuid,
                                           source_rel oid, segments bigint[])
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    stored lakehouse.publication_claims%ROWTYPE;
    ids bigint[];
    n integer;
    digest bytea;
BEGIN
    IF op IS NULL OR authority IS NULL OR remote_table IS NULL OR source_rel IS NULL
        OR segments IS NULL OR cardinality(segments) NOT BETWEEN 1 AND 1024
        OR array_ndims(segments) <> 1 THEN
        RAISE EXCEPTION 'claim requires a binding and 1 to 1024 segment IDs'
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
        RETURN stored.input_digest;
    END IF;

    -- Capture sealed each payload. Only IDs, counts and hashes are read
    -- under the claim locks, at most 1024 fixed 44-byte digest inputs.
    SELECT count(*), sha256(string_agg(int8send(seg_id) || int4send(row_count) ||
                                       payload_digest, ''::bytea ORDER BY seg_id))
      INTO n, digest
      FROM (SELECT seg_id, row_count, payload_digest FROM lakehouse.lakehouse_delta_segments
            WHERE seg_id = ANY(ids) AND relid = source_rel AND authority_id = authority
              AND table_uuid = remote_table AND NOT published
            ORDER BY seg_id FOR SHARE) AS eligible;
    IF n <> cardinality(ids) THEN
        RAISE EXCEPTION 'claim does not match the exact pending bound segments'
            USING ERRCODE = '55000';
    END IF;

    INSERT INTO lakehouse.publication_claims
        (operation_id, authority_id, table_uuid, relid, input_digest)
    VALUES (op, authority, remote_table, source_rel, digest)
    ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication operation or target already reserved'
            USING ERRCODE = '40001';
    END IF;
    INSERT INTO lakehouse.publication_members (seg_id, operation_id) SELECT id, op FROM unnest(ids) id;
    RETURN digest;
END $$;
REVOKE ALL ON FUNCTION lakehouse.claim_publication(uuid, uuid, uuid, oid, bigint[]) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.4--1.5.sql (version 1.5)
-- ===========================================================================
ALTER TABLE lakehouse.publication_claims
    ADD COLUMN owner_generation bigint NOT NULL DEFAULT 0 CHECK (owner_generation >= 0);

-- One attempt per operation in this profile. Its presence means the
-- request may have escaped. Keep the record even after verification.
CREATE TABLE lakehouse.publication_attempts (
    operation_id         uuid PRIMARY KEY REFERENCES lakehouse.publication_claims,
    owner_generation     bigint NOT NULL CHECK (owner_generation > 0),
    expected_parent      bigint,
    proposed_snapshot_id bigint NOT NULL CHECK (proposed_snapshot_id > 0),
    proposal_digest      bytea NOT NULL CHECK (octet_length(proposal_digest) = 32),
    CHECK (expected_parent IS NULL OR
           (expected_parent > 0 AND expected_parent <> proposed_snapshot_id))
) USING heap;
REVOKE ALL ON lakehouse.publication_attempts FROM PUBLIC;

-- Scheduling decides when to transfer ownership. Every transition that
-- can change the operation compares the current token under a row lock.
CREATE FUNCTION lakehouse.advance_publication_generation(op uuid, generation bigint)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    next_generation bigint;
BEGIN
    UPDATE lakehouse.publication_claims
       SET owner_generation = owner_generation + 1
     WHERE operation_id = op AND owner_generation = generation
       AND verified_snapshot_id IS NULL
     RETURNING owner_generation INTO next_generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication owner generation could not be advanced'
            USING ERRCODE = '40001';
    END IF;
    RETURN next_generation;
END $$;

-- CALL this as its own top-level transaction. A successful reply follows
-- the synchronous LOCAL commit, and only that caller can dispatch. A lost
-- reply leaves the same lookup-only state as a lost catalog reply.
CREATE PROCEDURE lakehouse.authorize_publication_send(
    IN op uuid, IN generation bigint, IN input_hash bytea, IN parent bigint,
    IN proposed bigint, IN proposal_hash bytea, OUT intent_xid xid)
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

    INSERT INTO lakehouse.publication_attempts
        (operation_id, owner_generation, expected_parent, proposed_snapshot_id, proposal_digest)
    VALUES (op, generation, parent, proposed, proposal_hash);
    intent_xid := pg_current_xact_id()::xid;
    COMMIT;
END $$;

-- Caller must supply verified acceptance evidence from the scoped catalog
-- adapter. Match that evidence to the current generation and exact attempt
-- before retiring any segment.
CREATE FUNCTION lakehouse.finalize_publication(
    op uuid, generation bigint, authority uuid, remote_table uuid, input_hash bytea,
    snapshot bigint, proposal_hash bytea)
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    attempt lakehouse.publication_attempts%ROWTYPE;
    members integer;
    completed integer;
BEGIN
    SELECT * INTO claim FROM lakehouse.publication_claims WHERE operation_id = op FOR UPDATE;
    IF NOT FOUND OR generation IS DISTINCT FROM claim.owner_generation OR generation = 0 THEN
        RAISE EXCEPTION 'stale publication owner generation' USING ERRCODE = '40001';
    END IF;
    SELECT * INTO attempt FROM lakehouse.publication_attempts WHERE operation_id = op;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication has no send intent' USING ERRCODE = '55000';
    END IF;
    IF (authority, remote_table, input_hash, snapshot, proposal_hash) IS DISTINCT FROM
       (claim.authority_id, claim.table_uuid, claim.input_digest,
        attempt.proposed_snapshot_id, attempt.proposal_digest) THEN
        RAISE EXCEPTION 'publication evidence does not match the recorded attempt'
            USING ERRCODE = '22023';
    END IF;
    SELECT count(*) INTO members FROM lakehouse.publication_members WHERE operation_id = op;
    IF claim.verified_snapshot_id = snapshot THEN
        RETURN members;
    END IF;

    UPDATE lakehouse.lakehouse_delta_segments AS segment
       SET published = true, published_snapshot_id = snapshot
      FROM lakehouse.publication_members AS member
     WHERE member.operation_id = op AND member.seg_id = segment.seg_id
       AND segment.authority_id = authority AND segment.table_uuid = remote_table
       AND segment.relid = claim.relid AND NOT segment.published;
    GET DIAGNOSTICS completed = ROW_COUNT;
    IF members = 0 OR completed <> members THEN
        RAISE EXCEPTION 'publication members do not match pending ledger rows'
            USING ERRCODE = '55000';
    END IF;
    UPDATE lakehouse.publication_claims SET verified_snapshot_id = snapshot WHERE operation_id = op;
    RETURN members;
END $$;

REVOKE ALL ON FUNCTION lakehouse.advance_publication_generation(uuid, bigint) FROM PUBLIC;
REVOKE ALL ON PROCEDURE lakehouse.authorize_publication_send(uuid, bigint, bytea, bigint, bigint, bytea)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.finalize_publication(uuid, bigint, uuid, uuid, bytea, bigint, bytea)
    FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.5--1.6.sql (version 1.6)
-- ===========================================================================
-- Old intents retained the digest only. Preserve that evidence and
-- require exact bounded bytes for every new authorization.
ALTER TABLE lakehouse.publication_attempts
    ADD COLUMN proposal_body bytea,
    ADD CONSTRAINT publication_proposal_body_size
        CHECK (proposal_body IS NOT NULL AND octet_length(proposal_body) BETWEEN 1 AND 65536)
        NOT VALID;

-- The existence of an intent fences replacement sends. Protect it even
-- from maintenance mistakes until a receipt-aware retention path exists.
CREATE FUNCTION lakehouse.guard_publication_attempt() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'publication attempts are immutable' USING ERRCODE = '55000';
END $$;
CREATE TRIGGER guard_publication_attempt
    BEFORE UPDATE OR DELETE ON lakehouse.publication_attempts
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_publication_attempt();
CREATE TRIGGER guard_publication_attempt_truncate
    BEFORE TRUNCATE ON lakehouse.publication_attempts
    FOR EACH STATEMENT EXECUTE FUNCTION lakehouse.guard_publication_attempt();
REVOKE ALL ON FUNCTION lakehouse.guard_publication_attempt() FROM PUBLIC;

DROP PROCEDURE lakehouse.authorize_publication_send(uuid, bigint, bytea, bigint, bigint, bytea);

-- CALL this as its own top-level transaction. A successful reply follows
-- the synchronous LOCAL commit, and only that caller can dispatch. A lost
-- reply leaves the same lookup-only state as a lost catalog reply.
CREATE PROCEDURE lakehouse.authorize_publication_send(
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

    IF body IS NULL OR octet_length(body) NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'publication proposal must contain 1 to 65536 request bytes'
            USING ERRCODE = '22023';
    END IF;
    IF sha256(body) <> proposal_hash THEN
        RAISE EXCEPTION 'publication proposal bytes do not match the supplied digest'
            USING ERRCODE = '22023';
    END IF;

    INSERT INTO lakehouse.publication_attempts
        (operation_id, owner_generation, expected_parent, proposed_snapshot_id, proposal_digest, proposal_body)
    VALUES (op, generation, parent, proposed, proposal_hash, body);
    intent_xid := pg_current_xact_id()::xid;
    COMMIT;
END $$;

REVOKE ALL ON PROCEDURE lakehouse.authorize_publication_send(uuid, bigint, bytea, bigint, bigint, bytea, bytea)
    FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.6--1.7.sql (version 1.7)
-- ===========================================================================
-- Version 1.7 is opt-in. The operator verifies the remote table and its
-- storage authority before enrollment. Foreground capture consumes only
-- local facts and never resolves or borrows the writer's remote credentials.
CREATE TABLE lakehouse.managed_capture_bindings (
    binding_id    uuid PRIMARY KEY,
    incarnation_id uuid NOT NULL,
    generation    bigint NOT NULL CHECK (generation > 0),
    relid         oid NOT NULL,
    authority_id  uuid NOT NULL,
    table_uuid    uuid NOT NULL,
    server_id     oid NOT NULL,
    target_identity text NOT NULL,
    catalog_endpoint text NOT NULL CHECK (catalog_endpoint <> ''),
    warehouse     text NOT NULL,
    object_endpoint text,
    storage_root  text NOT NULL,
    schema_id     integer NOT NULL CHECK (schema_id >= 0),
    spec_id       integer NOT NULL CHECK (spec_id >= 0),
    source_columns jsonb NOT NULL,
    UNIQUE (incarnation_id, generation),
    UNIQUE (binding_id, relid, authority_id, table_uuid)
) USING heap;

-- Presence means bound-required. Absence of an active binding means writes
-- fail closed, including between revoke and replacement enrollment.
CREATE TABLE lakehouse.managed_capture_state (
    relid            oid PRIMARY KEY,
    incarnation_id   uuid UNIQUE,
    generation       bigint NOT NULL DEFAULT 0,
    active_binding_id uuid REFERENCES lakehouse.managed_capture_bindings,
    CHECK ((incarnation_id IS NULL AND generation = 0 AND active_binding_id IS NULL)
           OR (incarnation_id IS NOT NULL AND generation > 0))
) USING heap;

ALTER TABLE lakehouse.lakehouse_delta_segments
    ADD COLUMN capture_binding_id uuid,
    ADD CHECK (capture_binding_id IS NULL OR authority_id IS NOT NULL),
    ADD FOREIGN KEY (capture_binding_id, relid, authority_id, table_uuid)
        REFERENCES lakehouse.managed_capture_bindings
        (binding_id, relid, authority_id, table_uuid);

CREATE TRIGGER guard_capture_binding_update
    BEFORE UPDATE OF capture_binding_id ON lakehouse.lakehouse_delta_segments
    FOR EACH ROW WHEN (OLD.capture_binding_id IS NOT NULL OR NEW.capture_binding_id IS NOT NULL)
    EXECUTE FUNCTION lakehouse.seal_publication_input();

CREATE FUNCTION lakehouse.check_capture_binding_insert() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    active_binding uuid;
BEGIN
    SELECT active_binding_id INTO active_binding FROM lakehouse.managed_capture_state
        WHERE relid = NEW.relid;
    IF (FOUND AND (active_binding IS NULL OR NEW.capture_binding_id IS DISTINCT FROM active_binding))
       OR (NOT FOUND AND NEW.capture_binding_id IS NOT NULL) THEN
        RAISE EXCEPTION 'managed capture binding changed or is inactive'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER check_capture_binding_insert
    BEFORE INSERT ON lakehouse.lakehouse_delta_segments
    FOR EACH ROW EXECUTE FUNCTION lakehouse.check_capture_binding_insert();

-- The first publication profile has a fixed local append shape. The operator
-- supplies the corresponding verified Iceberg schema and partition spec IDs.
CREATE FUNCTION lakehouse.capture_source_columns(target oid) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT COALESCE((
        SELECT jsonb_agg(
            CASE WHEN a.attisdropped THEN jsonb_build_array(a.attnum, true)
                 ELSE jsonb_build_array(a.attnum, false, a.attname, a.atttypid, a.atttypmod,
                                        a.attcollation, a.attnotnull, a.attgenerated)
            END ORDER BY a.attnum)
        FROM pg_attribute a WHERE a.attrelid = target AND a.attnum > 0
    ), '[]'::jsonb)
    FROM pg_class c JOIN pg_am am ON am.oid = c.relam
    WHERE c.oid = target AND c.relkind = 'r' AND c.relpersistence = 'p'
      AND NOT c.relispartition AND am.amname = 'lakehouse'
      AND NOT EXISTS (
          SELECT 1 FROM pg_attribute a
          WHERE a.attrelid = target AND a.attnum > 0
            AND NOT a.attisdropped AND a.attgenerated <> ''
      );
$$;

CREATE FUNCTION lakehouse.capture_lock_managed_table(target regclass) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    relation_name text;
BEGIN
    SELECT format('%I.%I', n.nspname, c.relname)
    INTO relation_name
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_am a ON a.oid = c.relam
    WHERE c.oid = target AND c.relkind = 'r' AND c.relpersistence = 'p'
      AND NOT c.relispartition AND a.amname = 'lakehouse';
    IF relation_name IS NULL THEN
        RAISE EXCEPTION 'capture requires a permanent nonpartitioned lakehouse table'
            USING ERRCODE = '42809';
    END IF;

    EXECUTE format('LOCK TABLE ONLY %s IN ACCESS EXCLUSIVE MODE', relation_name);

    -- A DROP/CREATE or ALTER may have won while this operator waited.
    IF to_regclass(relation_name) IS DISTINCT FROM target OR NOT EXISTS (
        SELECT 1 FROM pg_class c JOIN pg_am a ON a.oid = c.relam
        WHERE c.oid = target AND c.relkind = 'r' AND c.relpersistence = 'p'
          AND NOT c.relispartition AND a.amname = 'lakehouse'
    ) THEN
        RAISE EXCEPTION 'managed capture table changed while acquiring its lock'
            USING ERRCODE = '55000';
    END IF;
END $$;

CREATE FUNCTION lakehouse.capture_check_legacy_write(target regclass) RETURNS void
AS 'MODULE_PATHNAME', 'lakehouse_capture_check_legacy_write'
LANGUAGE C STRICT;

CREATE FUNCTION lakehouse.require_managed_capture(target regclass) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    -- The operator must see all prior commits after acquiring the DDL lock.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'managed capture transitions require READ COMMITTED'
            USING ERRCODE = '25001';
    END IF;
    PERFORM lakehouse.capture_lock_managed_table(target);
    PERFORM lakehouse.capture_check_legacy_write(target);
    IF EXISTS (
        SELECT 1 FROM lakehouse.lakehouse_delta_segments
        WHERE relid = target AND authority_id IS NULL AND NOT published
    ) THEN
        RAISE EXCEPTION 'reconcile pending legacy segments before requiring bound capture'
            USING ERRCODE = '55000';
    END IF;
    INSERT INTO lakehouse.managed_capture_state (relid) VALUES (target)
    ON CONFLICT ON CONSTRAINT managed_capture_state_pkey DO NOTHING;
END $$;

CREATE FUNCTION lakehouse.enroll_managed_capture(
    target regclass, target_identity text, server_name text, incarnation_id uuid,
    binding_id uuid, generation bigint, authority_id uuid, table_uuid uuid,
    storage_root text, schema_id integer, spec_id integer
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    prior lakehouse.managed_capture_state%ROWTYPE;
    server_oid oid;
    server_options text[];
    source_shape jsonb;
BEGIN
    IF target_identity IS NULL OR target_identity !~ '^[^.]+[.].+$'
       OR server_name IS NULL OR server_name <> server_name::name::text
       OR incarnation_id IS NULL OR binding_id IS NULL OR generation IS NULL OR generation < 1
       OR authority_id IS NULL OR table_uuid IS NULL OR storage_root IS NULL
       OR storage_root !~ '^s3://[^/]+/.+$'
       OR schema_id IS NULL OR schema_id < 0 OR spec_id IS NULL OR spec_id < 0 THEN
        RAISE EXCEPTION 'enrollment requires a verified catalog and table binding'
            USING ERRCODE = '22023';
    END IF;
    PERFORM lakehouse.require_managed_capture(target);
    source_shape := lakehouse.capture_source_columns(target);
    IF source_shape IS NULL THEN
        RAISE EXCEPTION 'managed capture requires a fixed table without generated columns'
            USING ERRCODE = '0A000';
    END IF;
    SELECT * INTO STRICT prior FROM lakehouse.managed_capture_state WHERE relid = target;
    IF prior.active_binding_id IS NOT NULL
       OR generation - 1 IS DISTINCT FROM prior.generation
       OR (prior.incarnation_id IS NOT NULL AND incarnation_id <> prior.incarnation_id)
       OR (prior.incarnation_id IS NULL AND EXISTS (
           SELECT 1 FROM lakehouse.managed_capture_bindings b
           WHERE b.incarnation_id = enroll_managed_capture.incarnation_id)) THEN
        RAISE EXCEPTION 'revoke the active binding before enrolling the next generation'
            USING ERRCODE = '55000';
    END IF;

    SELECT s.oid, s.srvoptions INTO server_oid, server_options
    FROM pg_foreign_server s JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
    WHERE s.srvname = server_name::name AND w.fdwname = 'lakehouse_fdw';
    IF server_oid IS NULL THEN
        RAISE EXCEPTION 'lakehouse server "%" does not exist', server_name
            USING ERRCODE = '42704';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_options_to_table(server_options)
        WHERE option_name NOT IN ('endpoint', 'warehouse', 's3_endpoint')
    ) THEN
        RAISE EXCEPTION 'enrollment requires a publisher server'
            USING ERRCODE = '0A000';
    END IF;
    INSERT INTO lakehouse.managed_capture_bindings (
        binding_id, incarnation_id, generation, relid, authority_id, table_uuid,
        server_id, target_identity, catalog_endpoint, warehouse, object_endpoint,
        storage_root, schema_id, spec_id, source_columns
    ) VALUES (
        binding_id, incarnation_id, generation, target, authority_id, table_uuid,
        server_oid, target_identity,
        (SELECT option_value FROM pg_options_to_table(server_options) WHERE option_name = 'endpoint'),
        COALESCE((SELECT option_value FROM pg_options_to_table(server_options) WHERE option_name = 'warehouse'), ''),
        (SELECT option_value FROM pg_options_to_table(server_options) WHERE option_name = 's3_endpoint'),
        storage_root, schema_id, spec_id, source_shape
    );
    UPDATE lakehouse.managed_capture_state s
        SET incarnation_id = enroll_managed_capture.incarnation_id,
            generation = enroll_managed_capture.generation,
            active_binding_id = enroll_managed_capture.binding_id
        WHERE s.relid = target;
END $$;

CREATE FUNCTION lakehouse.revoke_managed_capture(target regclass, binding_id uuid, generation bigint)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'managed capture transitions require READ COMMITTED'
            USING ERRCODE = '25001';
    END IF;
    PERFORM lakehouse.capture_lock_managed_table(target);
    UPDATE lakehouse.managed_capture_state s SET active_binding_id = NULL
    WHERE s.relid = target AND s.active_binding_id = revoke_managed_capture.binding_id
          AND s.generation = revoke_managed_capture.generation;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed capture binding changed or is inactive'
            USING ERRCODE = '55000';
    END IF;
END $$;

-- Serialize the old attachment path with bound-required admission. Retained
-- bindings are independent of this mutable legacy catalog.
CREATE FUNCTION lakehouse.guard_capture_legacy_attach() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    -- CREATE/ALTER/DROP and capture admission both lock the target.
    -- Existing legacy attachments are still accepted for an unenrolled table.
    IF EXISTS (SELECT 1 FROM pg_class WHERE oid = NEW.relid AND relkind = 'r') THEN
        EXECUTE format('LOCK TABLE ONLY %s IN ACCESS SHARE MODE', NEW.relid::regclass);
    END IF;
    IF EXISTS (SELECT 1 FROM lakehouse.managed_capture_state WHERE relid = NEW.relid) THEN
        RAISE EXCEPTION 'bound capture requires explicit enrollment'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER guard_capture_legacy_attach
    BEFORE INSERT OR UPDATE ON lakehouse.managed_tables
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_capture_legacy_attach();

CREATE OR REPLACE FUNCTION lakehouse.managed_tables_drop_gc() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM lakehouse.managed_capture_state
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects() WHERE object_type = 'table');
    DELETE FROM lakehouse.managed_tables
    WHERE relid IN (
        SELECT objid FROM pg_event_trigger_dropped_objects() WHERE object_type = 'table');
END $$;

REVOKE ALL ON lakehouse.managed_capture_state, lakehouse.managed_capture_bindings FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.capture_source_columns(oid),
    lakehouse.check_capture_binding_insert(),
    lakehouse.capture_check_legacy_write(regclass),
    lakehouse.capture_lock_managed_table(regclass),
    lakehouse.require_managed_capture(regclass),
    lakehouse.enroll_managed_capture(regclass, text, text, uuid, uuid, bigint, uuid, uuid, text, integer, integer),
    lakehouse.revoke_managed_capture(regclass, uuid, bigint),
    lakehouse.guard_capture_legacy_attach() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.7--1.8.sql (version 1.8)
-- ===========================================================================
-- A grant belongs to one immutable capture generation. Revocation is
-- permanent for this binding ID, including if the same route is enrolled again.
CREATE TABLE lakehouse.publication_send_grants (
    capture_binding_id uuid PRIMARY KEY REFERENCES lakehouse.managed_capture_bindings,
    catalog_prefix text NOT NULL,
    s3_region text NOT NULL,
    revoked boolean NOT NULL DEFAULT false
) USING heap;

-- Existing claims and intents retain NULL admission references. Migration
-- never infers authority to dispatch them from members or current enrollment.
ALTER TABLE lakehouse.publication_claims
    ADD COLUMN capture_binding_id uuid,
    ADD FOREIGN KEY (capture_binding_id, relid, authority_id, table_uuid)
        REFERENCES lakehouse.managed_capture_bindings
        (binding_id, relid, authority_id, table_uuid);
ALTER TABLE lakehouse.publication_attempts
    ADD COLUMN capture_binding_id uuid REFERENCES lakehouse.publication_send_grants;

CREATE FUNCTION lakehouse.guard_publication_admission() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_TABLE_NAME = 'publication_send_grants' AND TG_OP = 'UPDATE' THEN
        IF NOT OLD.revoked AND NEW.revoked
           AND (OLD.capture_binding_id, OLD.catalog_prefix, OLD.s3_region)
               IS NOT DISTINCT FROM (NEW.capture_binding_id, NEW.catalog_prefix, NEW.s3_region) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'publication admission evidence is immutable' USING ERRCODE = '55000';
END $$;

CREATE TRIGGER guard_publication_binding
    BEFORE UPDATE OR DELETE ON lakehouse.managed_capture_bindings
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_publication_admission();
CREATE TRIGGER guard_publication_grant
    BEFORE UPDATE OR DELETE ON lakehouse.publication_send_grants
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_publication_admission();
CREATE TRIGGER guard_publication_grant_truncate
    BEFORE TRUNCATE ON lakehouse.publication_send_grants
    FOR EACH STATEMENT EXECUTE FUNCTION lakehouse.guard_publication_admission();
CREATE TRIGGER guard_publication_claim_binding
    BEFORE UPDATE OF operation_id, authority_id, table_uuid, relid, input_digest, capture_binding_id
    ON lakehouse.publication_claims
    FOR EACH ROW WHEN (OLD.capture_binding_id IS NOT NULL)
    EXECUTE FUNCTION lakehouse.guard_publication_admission();

CREATE FUNCTION lakehouse.lock_active_publication_binding(binding uuid, source_rel oid) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    -- The state row is updated by revoke and removed by DROP. FOR SHARE
    -- conflicts with either transition and rechecks the predicate on wake.
    PERFORM FROM lakehouse.managed_capture_state s
    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.active_binding_id
    WHERE s.relid = source_rel AND b.relid = source_rel AND b.binding_id = binding
      AND (s.incarnation_id, s.generation) = (b.incarnation_id, b.generation)
    FOR SHARE OF s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication capture binding is inactive' USING ERRCODE = '55000';
    END IF;
END $$;

CREATE FUNCTION lakehouse.lock_publication_send_grant(binding uuid, source_rel oid) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM lakehouse.lock_active_publication_binding(binding, source_rel);
    PERFORM FROM lakehouse.publication_send_grants g
    WHERE g.capture_binding_id = binding AND NOT g.revoked
    FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication send grant is missing or revoked' USING ERRCODE = '55000';
    END IF;
END $$;

CREATE FUNCTION lakehouse.grant_publication_send(binding uuid, catalog_prefix text, s3_region text)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    source lakehouse.managed_capture_bindings%ROWTYPE;
BEGIN
    IF catalog_prefix IS NULL
       OR (catalog_prefix <> '' AND catalog_prefix !~ '^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$')
       OR s3_region IS NULL OR s3_region !~ '^[a-z0-9]+(-[a-z0-9]+)*$' THEN
        RAISE EXCEPTION 'publication requires an explicit REST prefix and object region'
            USING ERRCODE = '22023';
    END IF;
    SELECT * INTO source FROM lakehouse.managed_capture_bindings WHERE binding_id = binding;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication capture binding is unknown' USING ERRCODE = '55000';
    END IF;
    PERFORM lakehouse.lock_active_publication_binding(binding, source.relid);

    IF source.target_identity !~ '^[^.]+([.][^.]+)+$'
       OR source.catalog_endpoint !~ '^https?://[^/@?#[:space:]]+(/[^?#[:space:]]*)?$'
       OR source.object_endpoint IS NULL
       OR source.object_endpoint !~ '^https?://[^/@?#[:space:]]+/?$' THEN
        RAISE EXCEPTION 'publication requires explicit catalog and object routes'
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO lakehouse.publication_send_grants (capture_binding_id, catalog_prefix, s3_region)
    VALUES (binding, catalog_prefix, s3_region)
    ON CONFLICT (capture_binding_id) DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication binding already has a grant'
            USING ERRCODE = '55000';
    END IF;
END $$;

CREATE FUNCTION lakehouse.revoke_publication_send(binding uuid)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE lakehouse.publication_send_grants
    SET revoked = true WHERE capture_binding_id = binding AND NOT revoked;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication send grant is missing or revoked'
            USING ERRCODE = '55000';
    END IF;
END $$;

CREATE TYPE lakehouse.publication_binding_descriptor AS (
    binding_id uuid,
    incarnation_id uuid,
    binding_generation bigint,
    authority_id uuid,
    table_uuid uuid,
    server_id oid,
    catalog_endpoint text,
    catalog_prefix text,
    namespace_components text[],
    table_name text,
    warehouse text,
    object_endpoint text,
    s3_region text,
    storage_root text,
    schema_id integer,
    spec_id integer,
    ref_name text
);

CREATE VIEW lakehouse.publication_binding_descriptors AS
SELECT b.binding_id, b.incarnation_id, b.generation AS binding_generation,
       b.authority_id, b.table_uuid, b.server_id, b.catalog_endpoint, g.catalog_prefix,
       route.parts[1:cardinality(route.parts) - 1] AS namespace_components,
       route.parts[cardinality(route.parts)] AS table_name, b.warehouse, b.object_endpoint,
       g.s3_region, b.storage_root, b.schema_id, b.spec_id, 'main'::text AS ref_name
FROM lakehouse.managed_capture_bindings b
JOIN lakehouse.publication_send_grants g ON g.capture_binding_id = b.binding_id
CROSS JOIN LATERAL (SELECT string_to_array(b.target_identity, '.') AS parts) route;

-- Preserve the existing digest and membership protocol for both claim adapters.
CREATE FUNCTION lakehouse.claim_publication_inputs(
    op uuid, authority uuid, remote_table uuid, source_rel oid, segments bigint[], binding uuid)
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    stored lakehouse.publication_claims%ROWTYPE;
    ids bigint[];
    n integer;
    digest bytea;
BEGIN
    IF op IS NULL OR authority IS NULL OR remote_table IS NULL OR source_rel IS NULL
        OR segments IS NULL OR cardinality(segments) NOT BETWEEN 1 AND 1024
        OR array_ndims(segments) <> 1 THEN
        RAISE EXCEPTION 'claim requires a binding and 1 to 1024 segment IDs'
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

CREATE OR REPLACE FUNCTION lakehouse.claim_publication(
    op uuid, authority uuid, remote_table uuid, source_rel oid, segments bigint[])
RETURNS bytea LANGUAGE sql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
    SELECT lakehouse.claim_publication_inputs(op, authority, remote_table, source_rel, segments, NULL)
$$;

CREATE FUNCTION lakehouse.claim_managed_publication(op uuid, segments bigint[])
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    bindings uuid[];
    found_count integer;
    source lakehouse.managed_capture_bindings%ROWTYPE;
    digest bytea;
BEGIN
    IF op IS NULL OR segments IS NULL OR cardinality(segments) NOT BETWEEN 1 AND 1024
       OR array_ndims(segments) <> 1 THEN
        RAISE EXCEPTION 'claim requires an operation and 1 to 1024 segment IDs'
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

CREATE FUNCTION lakehouse.get_publication_send_binding(op uuid, generation bigint)
RETURNS SETOF lakehouse.publication_binding_descriptor
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    found_count integer;
    exact_binding boolean;
    observed_hash bytea;
BEGIN
    SELECT * INTO claim FROM lakehouse.publication_claims WHERE operation_id = op FOR UPDATE;
    IF NOT FOUND OR generation IS DISTINCT FROM claim.owner_generation OR generation = 0 THEN
        RAISE EXCEPTION 'stale publication owner generation' USING ERRCODE = '40001';
    END IF;
    IF claim.capture_binding_id IS NULL OR claim.verified_snapshot_id IS NOT NULL OR
       EXISTS (SELECT FROM lakehouse.publication_attempts WHERE operation_id = op) THEN
        RAISE EXCEPTION 'publication does not have a new send admission'
            USING ERRCODE = '55000';
    END IF;
    PERFORM lakehouse.lock_publication_send_grant(claim.capture_binding_id, claim.relid);

    SELECT count(*),
           bool_and(capture_binding_id IS NOT DISTINCT FROM claim.capture_binding_id AND NOT published),
           sha256(string_agg(int8send(seg_id) || int4send(row_count) || payload_digest,
                             ''::bytea ORDER BY seg_id))
    INTO found_count, exact_binding, observed_hash
    FROM (
        SELECT s.seg_id, s.row_count, s.payload_digest, s.capture_binding_id, s.published
        FROM lakehouse.publication_members m
        JOIN lakehouse.lakehouse_delta_segments s USING (seg_id)
        WHERE m.operation_id = op
        ORDER BY m.seg_id LIMIT 1025 FOR SHARE OF m, s
    ) exact_members;
    IF found_count NOT BETWEEN 1 AND 1024 OR exact_binding IS DISTINCT FROM true
       OR observed_hash IS DISTINCT FROM claim.input_digest THEN
        RAISE EXCEPTION 'publication members do not match the admitted binding and digest'
            USING ERRCODE = '55000';
    END IF;
    RETURN QUERY SELECT d.* FROM lakehouse.publication_binding_descriptors d
        WHERE d.binding_id = claim.capture_binding_id;
END $$;

CREATE FUNCTION lakehouse.get_publication_lookup_binding(op uuid)
RETURNS SETOF lakehouse.publication_binding_descriptor
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT d.* FROM lakehouse.publication_attempts a
    JOIN lakehouse.publication_claims c USING (operation_id)
    JOIN lakehouse.publication_binding_descriptors d
      ON d.binding_id = a.capture_binding_id AND d.binding_id = c.capture_binding_id
    WHERE a.operation_id = op
$$;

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

REVOKE ALL ON PROCEDURE lakehouse.authorize_publication_send(uuid, bigint, bytea, bigint, bigint, bytea, bytea)
    FROM PUBLIC;
REVOKE ALL ON lakehouse.publication_send_grants, lakehouse.publication_binding_descriptors FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.guard_publication_admission(),
    lakehouse.lock_active_publication_binding(uuid, oid),
    lakehouse.lock_publication_send_grant(uuid, oid),
    lakehouse.grant_publication_send(uuid, text, text),
    lakehouse.revoke_publication_send(uuid),
    lakehouse.claim_publication_inputs(uuid, uuid, uuid, oid, bigint[], uuid),
    lakehouse.claim_managed_publication(uuid, bigint[]),
    lakehouse.get_publication_send_binding(uuid, bigint),
    lakehouse.get_publication_lookup_binding(uuid) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.8--1.9.sql (version 1.9)
-- ===========================================================================
CREATE INDEX publication_open_managed_by_operation ON lakehouse.publication_claims (operation_id)
    WHERE verified_snapshot_id IS NULL AND capture_binding_id IS NOT NULL;

CREATE INDEX publication_pending_managed_by_segment ON lakehouse.lakehouse_delta_segments (seg_id)
    WHERE NOT published AND capture_binding_id IS NOT NULL;

-- Discovery provides scheduling hints from a single snapshot. It must never
-- grant a send, acquire a generation, take row locks or read request bodies.
-- Include held slots in a page so a caller can advance its cursor past them.
CREATE FUNCTION lakehouse.discover_managed_publication_claims(after_operation uuid, page_size integer)
RETURNS TABLE(operation_id uuid, owner_generation bigint, binding_id uuid, mode text)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF page_size IS NULL OR page_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'publication discovery requires a page size between 1 and 1024'
            USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH claim_page AS MATERIALIZED (
        SELECT c.operation_id, c.owner_generation, c.capture_binding_id, c.relid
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

-- Report the original payload size from the bytea metadata. Do not detoast,
-- return or parse the payload just to plan a bounded group under one binding.
CREATE FUNCTION lakehouse.discover_managed_publication_segments(after_segment bigint, page_size integer)
RETURNS TABLE(segment_id bigint, binding_id uuid, row_count integer, payload_bytes integer, eligible boolean)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF page_size IS NULL OR page_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'publication discovery requires a page size between 1 and 1024'
            USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH segment_page AS MATERIALIZED (
        SELECT s.seg_id, s.capture_binding_id, s.relid, s.authority_id, s.table_uuid,
               s.row_count, octet_length(s.payload) AS payload_bytes
        FROM lakehouse.lakehouse_delta_segments s
        WHERE NOT s.published AND s.capture_binding_id IS NOT NULL
          AND s.seg_id >= COALESCE(after_segment, '-9223372036854775808'::bigint)
          AND s.seg_id IS DISTINCT FROM after_segment
        ORDER BY s.seg_id
        LIMIT page_size
    )
    SELECT p.seg_id, p.capture_binding_id, p.row_count, p.payload_bytes,
           EXISTS (
               SELECT FROM lakehouse.managed_capture_state s
               JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.active_binding_id
               JOIN lakehouse.publication_send_grants g ON g.capture_binding_id = b.binding_id
               WHERE s.relid = p.relid AND b.relid = p.relid
                 AND b.binding_id = p.capture_binding_id
                 AND (s.incarnation_id, s.generation) = (b.incarnation_id, b.generation)
                 AND NOT g.revoked
           ) AND member.seg_id IS NULL AND reservation.operation_id IS NULL
    FROM segment_page p
    LEFT JOIN LATERAL (
        SELECT m.seg_id FROM lakehouse.publication_members m WHERE m.seg_id = p.seg_id LIMIT 1
    ) member ON true
    LEFT JOIN LATERAL (
        SELECT c.operation_id FROM lakehouse.publication_claims c
        WHERE c.authority_id = p.authority_id AND c.table_uuid = p.table_uuid
          AND c.verified_snapshot_id IS NULL
        LIMIT 1
    ) reservation ON true
    ORDER BY p.seg_id;
END $$;

REVOKE ALL ON FUNCTION lakehouse.discover_managed_publication_claims(uuid, integer),
                       lakehouse.discover_managed_publication_segments(bigint, integer) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.9--1.10.sql (version 1.10)
-- ===========================================================================
-- One snapshot gives the worker the operation, its immutable scope and any
-- retained intent. Lookup continues after the relation or its send grant retires.
CREATE FUNCTION lakehouse.load_managed_publication_job(op uuid)
RETURNS TABLE(operation_id uuid, authority_id uuid, table_uuid uuid, binding_id uuid,
              incarnation_id uuid, binding_generation bigint, owner_generation bigint,
              input_digest bytea, verified_snapshot_id bigint, attempt_owner_generation bigint,
              expected_parent bigint, proposed_snapshot_id bigint, proposal_digest bytea, proposal_body bytea)
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT c.operation_id, c.authority_id, c.table_uuid, b.binding_id, b.incarnation_id,
           b.generation, c.owner_generation, c.input_digest, c.verified_snapshot_id,
           a.owner_generation, a.expected_parent, a.proposed_snapshot_id, a.proposal_digest, a.proposal_body
    FROM lakehouse.publication_claims c
    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = c.capture_binding_id
    LEFT JOIN lakehouse.publication_attempts a USING (operation_id)
    WHERE c.operation_id = op
      AND (a.operation_id IS NULL OR a.capture_binding_id = b.binding_id)
$$;

-- The existing send fence locks the claim, grant and exact inputs. Measure
-- bytea lengths from TOAST metadata before returning any payload. Reconciliation
-- uses the retained proposal and never needs to load staged payloads.
CREATE FUNCTION lakehouse.load_managed_publication_members(
    op uuid, generation bigint, max_rows bigint, max_bytes bigint)
RETURNS TABLE(segment_id bigint, row_count integer, payload bytea)
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    total_rows bigint;
    total_bytes bigint;
BEGIN
    IF max_rows IS NULL OR max_rows <= 0 OR max_bytes IS NULL OR max_bytes <= 0 THEN
        RAISE EXCEPTION 'managed publication member budgets must be positive'
            USING ERRCODE = '22023';
    END IF;
    PERFORM FROM lakehouse.get_publication_send_binding(op, generation);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publication send admission is missing' USING ERRCODE = '55000';
    END IF;

    SELECT sum(s.row_count), sum(octet_length(s.payload)) INTO total_rows, total_bytes
    FROM lakehouse.publication_members m
    JOIN lakehouse.lakehouse_delta_segments s USING (seg_id)
    WHERE m.operation_id = op;
    IF total_rows > max_rows OR total_bytes > max_bytes THEN
        RAISE EXCEPTION 'managed publication exceeds its member budget'
            USING ERRCODE = '54000';
    END IF;

    RETURN QUERY
        SELECT s.seg_id, s.row_count, s.payload
        FROM lakehouse.publication_members m
        JOIN lakehouse.lakehouse_delta_segments s USING (seg_id)
        WHERE m.operation_id = op ORDER BY s.seg_id;
END $$;

REVOKE ALL ON FUNCTION lakehouse.load_managed_publication_job(uuid),
                       lakehouse.load_managed_publication_members(uuid, bigint, bigint, bigint)
FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.10--1.11.sql (version 1.11)
-- ===========================================================================
-- Launch one read-only worker using the caller's effective role and database.
-- Grant only to a dedicated login with read access to the managed ledger.
CREATE FUNCTION lakehouse.preflight_managed_publication_lookup(op uuid, generation bigint)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_preflight_managed_lookup'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.preflight_managed_publication_lookup(uuid, bigint)
FROM PUBLIC;

COMMENT ON FUNCTION lakehouse.preflight_managed_publication_lookup(uuid, bigint)
IS 'Read and verify one retained proposal in a native lookup worker; returns local evidence only';

-- ===========================================================================
-- from lakehouse--1.11--1.12.sql (version 1.12)
-- ===========================================================================
-- The operator approves a dedicated role-specific user mapping separately
-- from publication send authority. Store no credential values here.
CREATE TABLE lakehouse.publication_lookup_grants (
    binding_id uuid NOT NULL REFERENCES lakehouse.managed_capture_bindings,
    worker_role oid NOT NULL,
    mapping_id oid NOT NULL,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    PRIMARY KEY (binding_id, worker_role)
) USING heap;
REVOKE ALL ON lakehouse.publication_lookup_grants FROM PUBLIC;

CREATE FUNCTION lakehouse.reconcile_managed_publication_lookup(op uuid, generation bigint)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_reconcile_managed_lookup'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.reconcile_managed_publication_lookup(uuid, bigint)
FROM PUBLIC;

COMMENT ON FUNCTION lakehouse.reconcile_managed_publication_lookup(uuid, bigint)
IS 'Verify an existing retained proposal with scoped read credentials and finalize on accepted proof';

-- ===========================================================================
-- from lakehouse--1.12--1.13.sql (version 1.13)
-- ===========================================================================
CREATE FUNCTION lakehouse.hold_managed_publication_send(
    op uuid, generation bigint, input_hash bytea, parent bigint, proposed bigint,
    proposal_hash bytea, body bytea)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_lakehouse_hold_managed_publication_send'
LANGUAGE c VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.hold_managed_publication_send(uuid, bigint, bytea, bigint, bigint, bytea, bytea)
FROM PUBLIC;

COMMENT ON FUNCTION lakehouse.hold_managed_publication_send(uuid, bigint, bytea, bigint, bigint, bytea, bytea)
IS 'Retain one prepared managed proposal in a native top-level authorization transaction, then leave the operation lookup-only';

-- ===========================================================================
-- from lakehouse--1.13--1.14.sql (version 1.14)
-- ===========================================================================
-- An operator enrolls the exact role, mapping and independently approved
-- send target. Credential material stays in the foreign user mapping.
CREATE TABLE lakehouse.publication_native_send_grants (
    binding_id uuid NOT NULL REFERENCES lakehouse.managed_capture_bindings,
    worker_role oid NOT NULL,
    mapping_id oid NOT NULL,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    approved_target jsonb NOT NULL CHECK (jsonb_typeof(approved_target) = 'object'
        AND octet_length(approved_target::text) <= 16384),
    PRIMARY KEY (binding_id, worker_role)
) USING heap;
REVOKE ALL ON lakehouse.publication_native_send_grants FROM PUBLIC;

-- The diagnostic uses the same bounded ledger locks as a prospective
-- dispatcher. Give its session role no direct ledger mutation privileges.
CREATE FUNCTION lakehouse.load_native_send_preparation(op uuid, generation bigint)
RETURNS TABLE(job_json jsonb, approved_target jsonb, source_relid oid, mapping_id oid,
              server_id oid, expires_unix_seconds bigint,
              segment_ids bigint[], row_counts integer[], payloads bytea[])
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    approval record;
    binding lakehouse.publication_binding_descriptor;
    target jsonb;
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
    JOIN pg_catalog.pg_roles r ON r.oid = g.worker_role
    WHERE g.binding_id = claim.capture_binding_id AND r.rolname = session_user
      AND g.expires_at > clock_timestamp()
    FOR SHARE OF g;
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
    RETURN QUERY SELECT jsonb_build_object(
        'target', target, 'operation_id', claim.operation_id, 'owner_generation', claim.owner_generation,
        'input_digest', encode(claim.input_digest, 'hex'), 'observation', jsonb_build_object(
            'mode', 'send', 'operation_id', op, 'binding_id', claim.capture_binding_id, 'owner_generation', generation)),
        approval.approved_target, claim.relid, approval.mapping_id, approval.umserver, approval.expiry,
        array_agg(m.segment_id ORDER BY m.segment_id), array_agg(m.row_count ORDER BY m.segment_id),
        array_agg(m.payload ORDER BY m.segment_id)
    FROM lakehouse.load_managed_publication_members(op, generation, 65536, 8388608) m;
END $$;
REVOKE ALL ON FUNCTION lakehouse.load_native_send_preparation(uuid, bigint) FROM PUBLIC;

CREATE FUNCTION lakehouse.prepare_managed_publication_send(op uuid, generation bigint)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_lakehouse_prepare_managed_publication_send'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lakehouse.prepare_managed_publication_send(uuid, bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.prepare_managed_publication_send(uuid, bigint)
IS 'Verify scoped preparation for an acquired operation and discard the process-local proposal';

-- ===========================================================================
-- from lakehouse--1.14--1.15.sql (version 1.15)
-- ===========================================================================
-- The operator attests the independently checked retained main pin while
-- enrolling a new lineage. Old bindings receive no inferred anchor.
CREATE TABLE lakehouse.managed_read_anchors (
    binding_id uuid PRIMARY KEY REFERENCES lakehouse.managed_capture_bindings,
    snapshot_id bigint NOT NULL CHECK (snapshot_id > 0)
) USING heap;
CREATE TRIGGER guard_managed_read_anchor
    BEFORE UPDATE OR DELETE ON lakehouse.managed_read_anchors
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_publication_admission();
CREATE TRIGGER guard_managed_read_anchor_truncate
    BEFORE TRUNCATE ON lakehouse.managed_read_anchors
    FOR EACH STATEMENT EXECUTE FUNCTION lakehouse.guard_publication_admission();

CREATE FUNCTION lakehouse.enroll_managed_capture_with_anchor(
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
    INSERT INTO lakehouse.managed_read_anchors VALUES (binding_id, anchor_snapshot);
END $$;

-- An anchor follows only uninterrupted incarnations with the same source
-- shape and destination. A later generation cannot restore a broken chain.
CREATE FUNCTION lakehouse.get_managed_read_scope(target regclass, binding uuid)
RETURNS TABLE(incarnation_id uuid, authority_id uuid, table_uuid uuid,
              ref_name text, storage_root text, anchor_snapshot bigint)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT b.incarnation_id, b.authority_id, b.table_uuid, 'main'::text,
           b.storage_root, a.snapshot_id
    FROM lakehouse.managed_capture_state s
    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.active_binding_id
    JOIN lakehouse.managed_capture_bindings initial ON initial.incarnation_id = b.incarnation_id
        AND initial.generation = 1
    JOIN lakehouse.managed_read_anchors a ON a.binding_id = initial.binding_id
    WHERE s.relid = target AND b.relid = target AND b.binding_id = binding
      AND (s.incarnation_id, s.generation) = (b.incarnation_id, b.generation)
      AND b.source_columns = lakehouse.capture_source_columns(target)
      AND NOT EXISTS (
          SELECT FROM lakehouse.managed_capture_bindings prior
          WHERE prior.incarnation_id = b.incarnation_id
            AND (prior.relid, prior.authority_id, prior.table_uuid, prior.storage_root,
                 prior.target_identity, prior.catalog_endpoint, prior.warehouse, prior.object_endpoint,
                 prior.schema_id, prior.spec_id, prior.source_columns) IS DISTINCT FROM
                (b.relid, b.authority_id, b.table_uuid, b.storage_root,
                 b.target_identity, b.catalog_endpoint, b.warehouse, b.object_endpoint,
                 b.schema_id, b.spec_id, b.source_columns));
$$;

CREATE INDEX managed_read_segments_by_relation
    ON lakehouse.lakehouse_delta_segments (relid, seg_id) WHERE capture_binding_id IS NOT NULL;
CREATE INDEX managed_read_attempts_by_snapshot
    ON lakehouse.publication_attempts (proposed_snapshot_id, capture_binding_id)
    WHERE capture_binding_id IS NOT NULL;

-- Read these IDs under the original PostgreSQL MVCC snapshot. The sealed
-- payload remains on the MVCC row even when a publication becomes visible.
CREATE FUNCTION lakehouse.get_managed_read_visible_segments(target regclass, binding uuid)
RETURNS TABLE(segment_id bigint, row_count integer, payload_digest bytea)
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    lineage uuid;
    matched integer;
BEGIN
    SELECT s.incarnation_id INTO lineage FROM lakehouse.get_managed_read_scope(target, binding) s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed read anchor is unavailable or its scope changed'
            USING ERRCODE = '55000';
    END IF;
    RETURN QUERY
        SELECT s.seg_id, s.row_count, s.payload_digest
        FROM lakehouse.lakehouse_delta_segments s
        JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.capture_binding_id
        WHERE s.relid = target AND s.capture_binding_id IS NOT NULL AND b.incarnation_id = lineage
        ORDER BY s.seg_id LIMIT 16385;
    GET DIAGNOSTICS matched = ROW_COUNT;
    IF matched > 16384 THEN
        RAISE EXCEPTION 'managed read visible segment limit exceeded' USING ERRCODE = '54000';
    END IF;
END $$;

-- Accept a separately certified newest-first chain. Read ledger facts from
-- a fresh snapshot, independently from the reader's MVCC-visible rows.
-- NULL additions marks an unknown edge and every descendant of that edge.
CREATE FUNCTION lakehouse.get_managed_read_additions(target regclass, binding uuid, pins bigint[])
RETURNS TABLE(snapshot_id bigint, additions bigint[])
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    scope record;
    pin_count integer;
    operation_ids uuid[];
    receipt record;
    member_ids bigint[];
    member_digest bytea;
    all_members_match boolean;
    member_count integer := 0;
    complete boolean := true;
BEGIN
    SELECT * INTO scope FROM lakehouse.get_managed_read_scope(target, binding);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed read anchor is unavailable or its scope changed'
            USING ERRCODE = '55000';
    END IF;

    pin_count := cardinality(pins);
    IF pins IS NULL OR pin_count NOT BETWEEN 1 AND 512 OR array_ndims(pins) <> 1
       OR array_lower(pins, 1) <> 1 OR pins[pin_count] IS DISTINCT FROM scope.anchor_snapshot
       OR EXISTS (SELECT FROM unnest(pins) AS p(pin) WHERE p.pin IS NULL OR p.pin <= 0)
       OR (SELECT count(DISTINCT pin) FROM unnest(pins) AS p(pin)) <> pin_count THEN
        RAISE EXCEPTION 'managed read pins must be distinct and end at the enrollment snapshot'
            USING ERRCODE = '22023';
    END IF;

    FOR pin_index IN REVERSE pin_count..1 LOOP
        snapshot_id := pins[pin_index];
        additions := NULL;
        IF pin_index = pin_count THEN
            additions := '{}'::bigint[];
        ELSIF complete THEN
            -- Detect ambiguity before filtering by verified state or parent.
            SELECT ARRAY(
                SELECT a.operation_id FROM lakehouse.publication_attempts a
                JOIN lakehouse.managed_capture_bindings b ON b.binding_id = a.capture_binding_id
                WHERE a.proposed_snapshot_id = pins[pin_index] AND a.capture_binding_id IS NOT NULL
                  AND b.incarnation_id = scope.incarnation_id
                LIMIT 2
            ) INTO operation_ids;
            complete := cardinality(operation_ids) = 1;
            IF complete THEN
                SELECT c.input_digest, c.capture_binding_id INTO receipt
                FROM lakehouse.publication_claims c
                JOIN lakehouse.publication_attempts a USING (operation_id)
                WHERE c.operation_id = operation_ids[1]
                  AND c.relid = target AND c.authority_id = scope.authority_id
                  AND c.table_uuid = scope.table_uuid AND c.capture_binding_id = a.capture_binding_id
                  AND c.verified_snapshot_id = a.proposed_snapshot_id
                  AND a.expected_parent = pins[pin_index + 1];
                complete := FOUND;
            END IF;
            IF complete THEN
                SELECT array_agg(m.seg_id ORDER BY m.seg_id),
                       sha256(string_agg(int8send(m.seg_id) || int4send(m.row_count) ||
                                         m.payload_digest, ''::bytea ORDER BY m.seg_id)),
                       bool_and(m.capture_binding_id IS NOT DISTINCT FROM receipt.capture_binding_id
                                AND m.published IS TRUE
                                AND m.published_snapshot_id IS NOT DISTINCT FROM pins[pin_index]
                                AND m.payload_digest IS NOT NULL AND m.row_count IS NOT NULL)
                INTO member_ids, member_digest, all_members_match
                FROM (
                    SELECT m.seg_id, s.row_count, s.payload_digest, s.capture_binding_id,
                           s.published, s.published_snapshot_id
                    FROM lakehouse.publication_members m
                    LEFT JOIN lakehouse.lakehouse_delta_segments s USING (seg_id)
                    WHERE m.operation_id = operation_ids[1]
                    ORDER BY m.seg_id LIMIT 1025
                ) m;
                complete := all_members_match IS TRUE AND cardinality(member_ids) BETWEEN 1 AND 1024
                    AND member_digest IS NOT DISTINCT FROM receipt.input_digest;
                IF complete THEN
                    member_count := member_count + cardinality(member_ids);
                    IF member_count > 16384 THEN
                        RAISE EXCEPTION 'managed read membership limit exceeded' USING ERRCODE = '54000';
                    END IF;
                    additions := member_ids;
                END IF;
            END IF;
        END IF;
        RETURN NEXT;
    END LOOP;
END $$;

REVOKE ALL ON lakehouse.managed_read_anchors FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.enroll_managed_capture_with_anchor(
    regclass, text, text, uuid, uuid, uuid, uuid, text, integer, integer, bigint),
    lakehouse.get_managed_read_scope(regclass, uuid),
    lakehouse.get_managed_read_visible_segments(regclass, uuid),
    lakehouse.get_managed_read_additions(regclass, uuid, bigint[]) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.15--1.16.sql (version 1.16)
-- ===========================================================================
CREATE FUNCTION lakehouse.load_native_send_scope(op uuid, generation bigint)
RETURNS TABLE(job_json jsonb, approved_target jsonb, source_relid oid, mapping_id oid,
              server_id oid, expires_unix_seconds bigint, claim_digest bytea)
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    approval record;
    binding lakehouse.publication_binding_descriptor;
    target jsonb;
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
    RETURN QUERY SELECT jsonb_build_object(
        'target', target, 'operation_id', claim.operation_id, 'owner_generation', claim.owner_generation,
        'input_digest', encode(claim.input_digest, 'hex'), 'observation', jsonb_build_object(
            'mode', 'send', 'operation_id', op, 'binding_id', claim.capture_binding_id, 'owner_generation', generation)),
        approval.approved_target, claim.relid, approval.mapping_id, approval.umserver, approval.expiry,
        claim.input_digest;
END $$;
REVOKE ALL ON FUNCTION lakehouse.load_native_send_scope(uuid, bigint) FROM PUBLIC;

-- Keep 1.14's signature and privileges. The new dispatcher can revalidate
-- role and binding without reading the original capture bytes a second time.
CREATE OR REPLACE FUNCTION lakehouse.load_native_send_preparation(op uuid, generation bigint)
RETURNS TABLE(job_json jsonb, approved_target jsonb, source_relid oid, mapping_id oid,
              server_id oid, expires_unix_seconds bigint,
              segment_ids bigint[], row_counts integer[], payloads bytea[])
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    scope record;
BEGIN
    SELECT s.* INTO STRICT scope FROM lakehouse.load_native_send_scope(op, generation) s;
    RETURN QUERY SELECT scope.job_json, scope.approved_target, scope.source_relid, scope.mapping_id,
        scope.server_id, scope.expires_unix_seconds,
        array_agg(m.segment_id ORDER BY m.segment_id), array_agg(m.row_count ORDER BY m.segment_id),
        array_agg(m.payload ORDER BY m.segment_id)
    FROM lakehouse.load_managed_publication_members(op, generation, 65536, 8388608) m;
END $$;

CREATE FUNCTION lakehouse.dispatch_managed_publication_send(op uuid, generation bigint)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_lakehouse_dispatch_managed_publication_send'
LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lakehouse.dispatch_managed_publication_send(uuid, bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.dispatch_managed_publication_send(uuid, bigint)
IS 'Prepare, durably authorize and attempt one catalog send before read-only reconciliation';

-- ===========================================================================
-- from lakehouse--1.16--1.17.sql (version 1.17)
-- ===========================================================================
-- Secret-only operator servers have no FDW scan handler. Keep these options
-- separate from ordinary FDW mappings and their access-key-only transport.
CREATE FUNCTION lakehouse.validate_publication_credential_options(text[], oid)
RETURNS void AS 'MODULE_PATHNAME', 'pg_lakehouse_validate_publication_credentials'
LANGUAGE c STRICT;
REVOKE ALL ON FUNCTION lakehouse.validate_publication_credential_options(text[], oid) FROM PUBLIC;

CREATE FOREIGN DATA WRAPPER lakehouse_publication_credentials
    NO HANDLER VALIDATOR lakehouse.validate_publication_credential_options;
REVOKE ALL ON FOREIGN DATA WRAPPER lakehouse_publication_credentials FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.17--1.18.sql (version 1.18)
-- ===========================================================================
-- Read the durable attempt independently of the reader's data snapshot.
-- The caller supplies a certified head edge and a fresh SQL snapshot.
CREATE FUNCTION lakehouse.get_managed_read_pending_head(
    target regclass, binding uuid, child bigint, parent bigint)
RETURNS jsonb LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    scope record;
    evidence jsonb;
BEGIN
    IF child IS NULL OR parent IS NULL OR child <= 0 OR parent <= 0 OR child = parent THEN
        RAISE EXCEPTION 'managed pending head requires distinct positive snapshot IDs'
            USING ERRCODE = '22023';
    END IF;
    SELECT * INTO scope FROM lakehouse.get_managed_read_scope(target, binding);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed read anchor is unavailable or its scope changed'
            USING ERRCODE = '55000';
    END IF;

    -- Count all attempts in this lineage at the claimed pin before
    -- filtering by parent or finalization. Ambiguity proves nothing.
    WITH possible AS (
        SELECT a.operation_id, a.capture_binding_id, a.expected_parent, a.proposed_snapshot_id,
               a.proposal_digest, a.proposal_body, a.owner_generation, c.input_digest,
               c.owner_generation AS current_owner, c.verified_snapshot_id, b.schema_id, b.spec_id
        FROM lakehouse.publication_attempts a
        JOIN lakehouse.publication_claims c ON c.operation_id = a.operation_id
        JOIN lakehouse.managed_capture_bindings b ON b.binding_id = a.capture_binding_id
        WHERE a.proposed_snapshot_id = child AND a.capture_binding_id IS NOT NULL
          AND b.incarnation_id = scope.incarnation_id AND c.capture_binding_id = a.capture_binding_id
          AND c.relid = target AND (c.authority_id, c.table_uuid) = (scope.authority_id, scope.table_uuid)
        LIMIT 2
    )
    SELECT jsonb_build_object(
        'scope', jsonb_build_object('authority_id', scope.authority_id, 'table_uuid', scope.table_uuid,
            'ref_name', scope.ref_name, 'incarnation_id', scope.incarnation_id, 'storage_root', scope.storage_root),
        'schema_id', p.schema_id, 'spec_id', p.spec_id,
        'operation_id', p.operation_id, 'input_digest', encode(p.input_digest, 'hex'),
        'expected_parent', p.expected_parent::text, 'snapshot_id', p.proposed_snapshot_id::text,
        'proposal_digest', encode(p.proposal_digest, 'hex'), 'proposal_body', encode(p.proposal_body, 'hex'),
        'current_owner', p.current_owner, 'intent_owner', p.owner_generation, 'members', batch.members)
    INTO evidence
    FROM possible p
    CROSS JOIN LATERAL (
        SELECT count(*) AS n, bool_and(m.capture_binding_id IS NOT DISTINCT FROM p.capture_binding_id
            AND m.published IS FALSE AND m.published_snapshot_id IS NULL
            AND m.payload_digest IS NOT NULL AND octet_length(m.payload_digest) = 32
            AND m.row_count IS NOT NULL AND m.row_count > 0) AS held,
            jsonb_agg(jsonb_build_object('segment_id', m.seg_id::text, 'row_count', m.row_count,
                'payload_digest', encode(m.payload_digest, 'hex')) ORDER BY m.seg_id) AS members
        FROM (
            SELECT pm.seg_id, s.capture_binding_id, s.row_count, s.published,
                   s.published_snapshot_id, s.payload_digest
            FROM lakehouse.publication_members pm
            LEFT JOIN lakehouse.lakehouse_delta_segments s USING (seg_id)
            WHERE pm.operation_id = p.operation_id
            ORDER BY pm.seg_id LIMIT 1025
        ) m
    ) batch
    WHERE (SELECT count(*) FROM possible) = 1 AND p.expected_parent = parent
      AND p.verified_snapshot_id IS NULL AND octet_length(p.proposal_body) BETWEEN 1 AND 65536
      AND batch.n BETWEEN 1 AND 1024 AND batch.held IS TRUE;
    RETURN evidence;
END $$;

-- Hold the statement data snapshot while loading only the selected overlay.
-- This read uses one MVCC snapshot for scope, preflight and payloads. In
-- particular it must not switch to the latest ledger observation.
CREATE FUNCTION lakehouse.load_managed_read_overlay(
    target regclass, binding uuid, segments bigint[], max_rows bigint, max_bytes bigint)
RETURNS TABLE(segment_id bigint, row_count integer, payload_digest bytea, payload bytea)
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    lineage uuid;
    requested integer;
    matched integer;
    total_rows bigint;
    total_bytes bigint;
BEGIN
    IF max_rows IS NULL OR max_rows NOT BETWEEN 1 AND 65536
       OR max_bytes IS NULL OR max_bytes NOT BETWEEN 1 AND 8388608 THEN
        RAISE EXCEPTION 'managed read overlay budgets exceed the supported limits'
            USING ERRCODE = '22023';
    END IF;
    requested := cardinality(segments);
    IF segments IS NULL OR requested > 16384 OR (requested > 0 AND
       (array_ndims(segments) <> 1 OR array_lower(segments, 1) <> 1
        OR EXISTS (
            SELECT FROM unnest(segments) WITH ORDINALITY AS x(id, pos)
            WHERE x.id IS NULL OR x.id <= 0 OR x.id <= segments[x.pos - 1]
        ))) THEN
        RAISE EXCEPTION 'managed read overlay requires bounded, strictly ascending segment IDs'
            USING ERRCODE = '22023';
    END IF;

    SELECT s.incarnation_id INTO lineage FROM lakehouse.get_managed_read_scope(target, binding) s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed read anchor is unavailable or its scope changed'
            USING ERRCODE = '55000';
    END IF;
    IF requested = 0 THEN
        RETURN;
    END IF;

    SELECT count(*), sum(s.row_count), sum(octet_length(s.payload))
    INTO matched, total_rows, total_bytes
    FROM lakehouse.lakehouse_delta_segments s
    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.capture_binding_id
    WHERE s.seg_id = ANY(segments) AND s.relid = target AND b.incarnation_id = lineage
      AND s.row_count > 0 AND octet_length(s.payload_digest) = 32;
    IF matched <> requested THEN
        RAISE EXCEPTION 'managed read overlay payload is unavailable in this snapshot'
            USING ERRCODE = '55000';
    END IF;
    IF total_rows > max_rows OR total_bytes > max_bytes THEN
        RAISE EXCEPTION 'managed read overlay exceeds its payload budget'
            USING ERRCODE = '54000';
    END IF;

    RETURN QUERY
        SELECT s.seg_id, s.row_count, s.payload_digest, s.payload
        FROM lakehouse.lakehouse_delta_segments s
        JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.capture_binding_id
        WHERE s.seg_id = ANY(segments) AND s.relid = target AND b.incarnation_id = lineage
        ORDER BY s.seg_id;
END $$;

REVOKE ALL ON FUNCTION lakehouse.get_managed_read_pending_head(regclass, uuid, bigint, bigint),
    lakehouse.load_managed_read_overlay(regclass, uuid, bigint[], bigint, bigint) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.18--1.19.sql (version 1.19)
-- ===========================================================================
-- Operator-approved Read admission (managed visibility, spec 03
-- "Admission before the native cut"): exact role-specific credential
-- mapping for one capture binding generation. Scope identity is derived
-- from the binding at admission time, never stored here.
CREATE TABLE lakehouse.managed_read_grants (
    binding_id uuid NOT NULL REFERENCES lakehouse.managed_capture_bindings,
    reader_role oid NOT NULL,
    mapping_id oid NOT NULL,
    catalog_prefix text NOT NULL DEFAULT '',
    s3_region text NOT NULL DEFAULT 'us-east-1',
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    revoked boolean NOT NULL DEFAULT false,
    PRIMARY KEY (binding_id, reader_role)
) USING heap;
REVOKE ALL ON lakehouse.managed_read_grants FROM PUBLIC;
CREATE TRIGGER guard_managed_read_grant
    BEFORE UPDATE OR DELETE ON lakehouse.managed_read_grants
    FOR EACH ROW EXECUTE FUNCTION lakehouse.guard_publication_admission();
DO $$ BEGIN
    -- The row is the operator's current read decision: rotation updates
    -- the credential fields (the admission fingerprint tracks any option
    -- change), never the identity. DELETE is forbidden.
    CREATE OR REPLACE FUNCTION lakehouse.guard_publication_admission() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $fn$
    BEGIN
        IF TG_TABLE_NAME = 'publication_send_grants' AND TG_OP = 'UPDATE' THEN
            IF NOT OLD.revoked AND NEW.revoked
               AND (OLD.capture_binding_id, OLD.catalog_prefix, OLD.s3_region)
                   IS NOT DISTINCT FROM (NEW.capture_binding_id, NEW.catalog_prefix, NEW.s3_region) THEN
                RETURN NEW;
            END IF;
        END IF;
        IF TG_TABLE_NAME = 'managed_read_grants' AND TG_OP = 'UPDATE' THEN
            -- The row is the operator's CURRENT read decision, not sealed
            -- admission evidence: rotation may update the mapping, prefix,
            -- region, expiry and the revoked flag, but never the identity.
            IF (OLD.binding_id, OLD.reader_role) = (NEW.binding_id, NEW.reader_role) THEN
                RETURN NEW;
            END IF;
        END IF;
        RAISE EXCEPTION 'publication admission evidence is immutable' USING ERRCODE = '55000';
    END $fn$;
END $$;
CREATE TRIGGER guard_managed_read_grant_truncate
    BEFORE TRUNCATE ON lakehouse.managed_read_grants
    FOR EACH STATEMENT EXECUTE FUNCTION lakehouse.guard_publication_admission();

-- Grant one reader role: the mapping must be ROLE-SPECIFIC (rejects a
-- PUBLIC mapping structurally) on the dedicated publication-credential
-- wrapper and carry purpose=read. The C side re-validates
-- authoritatively at use time.
CREATE FUNCTION lakehouse.grant_managed_read(
    binding uuid, reader regrole, mapping oid,
    catalog_prefix text DEFAULT '', s3_region text DEFAULT 'us-east-1',
    ttl interval DEFAULT '15 minutes')
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF ttl <= interval '0' THEN
        RAISE EXCEPTION 'managed read grant ttl must be positive'
            USING ERRCODE = '22023';
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM pg_user_mapping m,
             pg_foreign_server s,
             pg_foreign_data_wrapper w,
             unnest(m.umoptions) opt
        WHERE m.oid = mapping
          AND m.umuser = reader
          AND s.oid = m.umserver
          AND w.oid = s.srvfdw
          AND w.fdwname = 'lakehouse_publication_credentials'
          AND opt = 'purpose=read')
    THEN
        RAISE EXCEPTION 'managed read grant requires a role-specific '
                        'mapping with purpose=read on the publication '
                        'credential server'
            USING ERRCODE = '42501';
    END IF;
    INSERT INTO lakehouse.managed_read_grants
        (binding_id, reader_role, mapping_id, catalog_prefix, s3_region, expires_at)
    VALUES (binding, reader, mapping, catalog_prefix, s3_region,
            clock_timestamp() + ttl)
    ON CONFLICT (binding_id, reader_role) DO UPDATE
        SET mapping_id = EXCLUDED.mapping_id,
            catalog_prefix = EXCLUDED.catalog_prefix,
            s3_region = EXCLUDED.s3_region,
            expires_at = EXCLUDED.expires_at,
            revoked = false;
END;
$$;

CREATE FUNCTION lakehouse.revoke_managed_read(binding uuid, reader regrole)
RETURNS void LANGUAGE sql AS $$
    UPDATE lakehouse.managed_read_grants SET revoked = true
    WHERE binding_id = binding AND reader_role = reader AND NOT revoked
$$;

-- Admission for one bound table under one checked role: one row or
-- nothing. SECURITY DEFINER so the read scope is resolved without
-- granting the reader any ledger privilege; the reader_role parameter is
-- the CHECKED role (executor passes GetUserId()/checkAsUser), so a
-- definer view cannot widen admission. Zero rows for unadmitted,
-- revoked, rotated, shape-drifted or expired bindings.
CREATE FUNCTION lakehouse.admit_managed_read(target regclass, reader regrole)
RETURNS TABLE(binding_id uuid, reader_role oid, mapping_id oid, server_id oid,
              expires_unix_seconds bigint,
              incarnation_id uuid, authority_id uuid, table_uuid uuid,
              ref_name text, storage_root text, anchor_snapshot bigint,
              schema_id integer, spec_id integer, target_identity text,
              catalog_endpoint text, catalog_prefix text, s3_region text,
              s3_endpoint text, mapping_fingerprint text)
LANGUAGE sql VOLATILE STRICT SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
    SELECT g.binding_id, g.reader_role, g.mapping_id, m.umserver,
           floor(extract(epoch FROM g.expires_at))::bigint,
           b.incarnation_id, b.authority_id, b.table_uuid, 'main'::text,
           b.storage_root, a.snapshot_id, b.schema_id, b.spec_id,
           b.target_identity, b.catalog_endpoint, g.catalog_prefix, g.s3_region,
           b.object_endpoint,
           md5(coalesce(to_jsonb(m.umoptions)::text, 'null'))
    FROM lakehouse.managed_capture_state s
    JOIN lakehouse.managed_read_grants g
      ON g.binding_id = s.active_binding_id AND g.reader_role = reader::oid
     AND g.expires_at > clock_timestamp() AND NOT g.revoked
    JOIN pg_user_mapping m ON m.oid = g.mapping_id AND m.umuser = g.reader_role
    JOIN lakehouse.managed_capture_bindings b ON b.binding_id = g.binding_id
    JOIN lakehouse.managed_capture_bindings initial
      ON initial.incarnation_id = b.incarnation_id AND initial.generation = 1
    JOIN lakehouse.managed_read_anchors a ON a.binding_id = initial.binding_id
    WHERE s.relid = target
      AND (s.incarnation_id, s.generation) = (b.incarnation_id, b.generation)
      AND b.source_columns = lakehouse.capture_source_columns(target)
      AND NOT EXISTS (
          SELECT FROM lakehouse.managed_capture_bindings prior
          WHERE prior.incarnation_id = b.incarnation_id
            AND (prior.relid, prior.authority_id, prior.table_uuid, prior.storage_root,
                 prior.target_identity, prior.catalog_endpoint, prior.warehouse, prior.object_endpoint,
                 prior.schema_id, prior.spec_id, prior.source_columns) IS DISTINCT FROM
                (b.relid, b.authority_id, b.table_uuid, b.storage_root,
                 b.target_identity, b.catalog_endpoint, b.warehouse, b.object_endpoint,
                 b.schema_id, b.spec_id, b.source_columns))
$$;
REVOKE ALL ON FUNCTION lakehouse.admit_managed_read(regclass, regrole),
    lakehouse.grant_managed_read(uuid, regrole, oid, text, text, interval),
    lakehouse.revoke_managed_read(uuid, regrole) FROM PUBLIC;

-- Retention of each lineage segment's sealed payload, read under the
-- CALLER's statement snapshot (the overlay is STABLE there). select_cut
-- refuses any cut whose overlay needs a reclaimed payload. Mirrors the
-- guarded shape of get_managed_read_visible_segments.
CREATE FUNCTION lakehouse.get_managed_read_segment_retention(target regclass, binding uuid)
RETURNS TABLE(segment_id bigint, payload_retained boolean)
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    lineage uuid;
    matched integer;
BEGIN
    SELECT s.incarnation_id INTO lineage FROM lakehouse.get_managed_read_scope(target, binding) s;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'managed read anchor is unavailable or its scope changed'
            USING ERRCODE = '55000';
    END IF;
    RETURN QUERY
        SELECT s.seg_id, s.payload IS NOT NULL
        FROM lakehouse.lakehouse_delta_segments s
        JOIN lakehouse.managed_capture_bindings b ON b.binding_id = s.capture_binding_id
        WHERE s.relid = target AND s.capture_binding_id IS NOT NULL AND b.incarnation_id = lineage
        ORDER BY s.seg_id LIMIT 16385;
    GET DIAGNOSTICS matched = ROW_COUNT;
    IF matched > 16384 THEN
        RAISE EXCEPTION 'managed read visible segment limit exceeded' USING ERRCODE = '54000';
    END IF;
END $$;
REVOKE ALL ON FUNCTION lakehouse.get_managed_read_segment_retention(regclass, uuid) FROM PUBLIC;

-- Backend-local evidence of the last demand-time installed managed cut
-- ({"pin": ..., "overlay": [...]}), for the fixture drill and operator
-- debugging. NULL before the first bound scan of this backend.
CREATE FUNCTION lakehouse.managed_read_cut_evidence() RETURNS jsonb
AS 'MODULE_PATHNAME', 'lakehouse_managed_read_cut_evidence'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION lakehouse.managed_read_cut_evidence() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.19--1.20.sql (version 1.20)
-- ===========================================================================
-- Metadata-only COUNT fast path for capture-bound tables (spec 03,
-- "managed COUNT"): the planner rewrite routes bound count(*) here
-- instead of the ledger-sum shortcut. The C function computes the cut's
-- two disjoint parts (published base from Parquet metadata + overlay
-- ledger row_count) without opening data files.
CREATE FUNCTION lakehouse.managed_count_cut(regclass) RETURNS bigint
AS 'MODULE_PATHNAME', 'lakehouse_managed_count_cut'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

-- ===========================================================================
-- from lakehouse--1.20--1.21.sql (version 1.21)
-- ===========================================================================
-- Foreground flush with a typed receipt (spec 17 section 3 publish-and-wait):
-- drains the relation's unpublished staged segments synchronously (same
-- machinery, same failures as lakehouse.publish_staged) and returns the
-- verified snapshot id. state: 'no change' | 'published'. Serverless
-- flush-before-shutdown: call before stopping a writer.
CREATE FUNCTION lakehouse.publish_table(target regclass,
    OUT published_segments integer, OUT snapshot_id bigint, OUT state text)
AS 'MODULE_PATHNAME', 'pg_lakehouse_publish_table'
LANGUAGE C VOLATILE;

-- ===========================================================================
-- from lakehouse--1.21--1.22.sql (version 1.22)
-- ===========================================================================
-- ---------------------------------------------------------------------------
-- Spec 19 section 4 (L0 telemetry): extension-internal query stats.
--
-- lakehouse.query_stats is INTERNAL (same posture as the staged-delta
-- store): created by this script, REVOKE ALL FROM PUBLIC, written by the
-- capture hooks as the table owner. Tenant admins own it (the extension
-- owner); no role sees it unless the admin grants explicitly. Latest
-- records live here; the admin-only flush drains aged rows into the
-- tenant's managed Iceberg archive (object store) via publish_table.
-- ---------------------------------------------------------------------------

CREATE TABLE lakehouse.query_stats (
    captured_at    timestamptz NOT NULL DEFAULT now(),
    dbid           oid NOT NULL,
    userid         oid NOT NULL,
    queryid        bigint NOT NULL,
    rows           bigint,          -- DML rows; NULL for SELECT (v1)
    total_ms       double precision,
    foreign_scans  integer NOT NULL DEFAULT 0
) USING heap;
CREATE INDEX lakehouse_query_stats_captured_idx
    ON lakehouse.query_stats (captured_at);
REVOKE ALL ON lakehouse.query_stats FROM PUBLIC;

-- Explicit, audited operator-share consent: a single-row ledger. Sharing
-- stats with the operator account NEVER happens implicitly --
-- share_query_stats_with_operator fails closed (55000) until an admin
-- grants here. The user trains on their own patterns via query_stats
-- directly; the operator trains on fleet data only across consented
-- tenants.
CREATE TABLE lakehouse.telemetry_consent (
    id              boolean PRIMARY KEY DEFAULT true CHECK (id),
    granted         boolean NOT NULL DEFAULT false,
    endpoint        text,
    CONSTRAINT telemetry_consent_endpoint CHECK (
        (NOT granted) OR (endpoint IS NOT NULL)),
    consent_version text NOT NULL DEFAULT 'v1',
    granted_by      name,
    granted_at      timestamptz,
    shared_at       timestamptz
) USING heap;
REVOKE ALL ON lakehouse.telemetry_consent FROM PUBLIC;
INSERT INTO lakehouse.telemetry_consent (id) VALUES (true);

-- Admin consent gate (exec revoked from PUBLIC below): record who
-- consented, when, and to which operator endpoint.
CREATE FUNCTION lakehouse.grant_operator_telemetry(endpoint text)
RETURNS void
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse
AS $$
    UPDATE lakehouse.telemetry_consent
    SET granted = true, endpoint = grant_operator_telemetry.endpoint,
        granted_by = session_user::text::name, granted_at = now()
    WHERE id;
$$;

CREATE FUNCTION lakehouse.revoke_operator_telemetry()
RETURNS void
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse
AS $$
    UPDATE lakehouse.telemetry_consent
    SET granted = false, shared_at = NULL
    WHERE id;
$$;

-- Drain latest records into the tenant's managed Iceberg archive and
-- publish them to object storage. Requires the archive table to exist
-- (bootstrap: CREATE TABLE lakehouse.query_stats_archive (...) USING
-- lakehouse + lakehouse.attach_table) -- without it the flush is a
-- documented no-op so the heap table keeps buffering under retention.
CREATE FUNCTION lakehouse.flush_query_stats(
    OUT archived integer, OUT snapshot_id bigint, OUT state text)
RETURNS record
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse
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

    WITH moved AS (
        DELETE FROM lakehouse.query_stats RETURNING *
    ), ins AS (
        INSERT INTO lakehouse.query_stats_archive
            (captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans)
        -- naive archive column: normalize to UTC wall-clock (AT TIME
        -- ZONE on a timestamptz yields the UTC reading regardless of
        -- the session zone)
        SELECT captured_at AT TIME ZONE 'UTC', dbid::bigint,
               userid::bigint, queryid, rows, total_ms, foreign_scans
        FROM moved
        RETURNING 1
    )
    SELECT count(*) INTO v_archived FROM ins;

    IF v_pubstate = 'published' THEN
        archived := v_segs; snapshot_id := v_snap; state := 'published';
    ELSIF v_archived > 0 THEN
        archived := v_archived; snapshot_id := NULL; state := 'staged';
    ELSE
        archived := 0; snapshot_id := NULL; state := 'no change';
    END IF;
END;
$$;

-- Same drain, gated on the consent ledger. WITHOUT consent: fail closed.
-- WITH consent: drain + publish + stamp the ledger (the transport of the
-- published batch into the operator's own warehouse is the follow-up
-- slice per spec 19 section 4).
CREATE FUNCTION lakehouse.share_query_stats_with_operator(
    OUT shared integer, OUT snapshot_id bigint, OUT state text)
RETURNS record
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, lakehouse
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

REVOKE EXECUTE ON FUNCTION lakehouse.grant_operator_telemetry(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION lakehouse.revoke_operator_telemetry() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION lakehouse.flush_query_stats() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION lakehouse.share_query_stats_with_operator() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.22--1.23.sql (version 1.23)
-- ===========================================================================
-- ---------------------------------------------------------------------------
-- Spec 19 section 4b (L0 physical stats collector): per-scan table statistics.
--
-- lakehouse.table_stats is INTERNAL (same posture as query_stats): created
-- by this script, REVOKE ALL FROM PUBLIC, written by the collector hooks as
-- the table owner. One row per completed foreign-scan executor, keyed by
-- (dbid, relid, endpoint, ns_table, snapshot_id). All values come from
-- structures the scan already parsed -- no additional origin requests.
-- Column-level stats (value_counts composition, filterability tiers) are
-- the follow-up slice (new core FFI).
-- ---------------------------------------------------------------------------

CREATE TABLE lakehouse.table_stats (
    captured_at    timestamptz NOT NULL DEFAULT now(),
    dbid           oid NOT NULL,
    relid          oid NOT NULL,
    endpoint       text NOT NULL,
    ns_table       text NOT NULL,
    snapshot_id    bigint NOT NULL,
    row_count      bigint,
    files_total    integer,
    files_pruned   integer,
    scan_tasks     integer,
    total_bytes    bigint,
    has_deletes    boolean
) USING heap;
CREATE INDEX lakehouse_table_stats_rel_idx
    ON lakehouse.table_stats (relid, snapshot_id);
REVOKE ALL ON lakehouse.table_stats FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.23--1.24.sql (version 1.24)
-- ===========================================================================
-- ---------------------------------------------------------------------------
-- Spec 19 section 4b (L0 physical stats collector, column half): composed
-- per-column manifest statistics with the derived filterability tier.
-- Same INTERNAL posture as table_stats (REVOKE ALL FROM PUBLIC,
-- owner-context writes). value_count_upper is the EXPLICIT upper bound
-- (value_counts summed across files -- values repeat across files);
-- tier derivation per the fixed section 4b rules (T2 <=100 distinct AND <=5%
-- of rows; T1 >100 with bounds; T3 boolean/temporal; T4 unfilterable;
-- T0 partition columns deferred until the spec FFI exists).
-- ---------------------------------------------------------------------------

CREATE TABLE lakehouse.column_stats (
    captured_at        timestamptz NOT NULL DEFAULT now(),
    dbid               oid NOT NULL,
    relid              oid NOT NULL,
    ns_table           text NOT NULL,
    snapshot_id        bigint NOT NULL,
    field_name         text NOT NULL,
    field_id           bigint NOT NULL,
    datatype_class     text NOT NULL,
    null_count         bigint NOT NULL,
    value_count_upper  bigint NOT NULL,
    has_bounds         boolean NOT NULL,
    metrics_covered    boolean NOT NULL,
    tier               text NOT NULL
) USING heap;

-- NOTE: composition is over the PLANNED (post-pruning) file subset, so
-- tier is scan-dependent -- the same (snapshot, field) can legitimately
-- record different tiers from a pruned vs a full scan.
CREATE INDEX lakehouse_column_stats_rel_idx
    ON lakehouse.column_stats (relid, snapshot_id);
REVOKE ALL ON lakehouse.column_stats FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.24--1.25.sql (version 1.25)
-- ===========================================================================
-- ---------------------------------------------------------------------------
-- Spec 15 section 6.3a measurement gate: expose the per-backend immutable-path
-- block cache's diagnostic counters as lakehouse.cache_stats(). One row
-- of BIGINTs (hits, misses, fetched_bytes, used_bytes, entries) read
-- from the Rust BlockCache -- diagnostics ONLY, never a policy input and
-- never a second store (section 6.3a: "the metadata/stats cache the reader
-- needs IS the block cache"). The R6 result-cache layer (section 6.4) is gated
-- on these measurements.
-- ---------------------------------------------------------------------------

CREATE FUNCTION lakehouse.cache_stats(
    OUT hits          bigint,
    OUT misses        bigint,
    OUT fetched_bytes bigint,
    OUT used_bytes    bigint,
    OUT entries       bigint)
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

COMMENT ON FUNCTION lakehouse.cache_stats() IS
	'per-backend Iceberg block-cache diagnostics (spec 15 section 6.3a measurement gate)';

-- ===========================================================================
-- from lakehouse--1.25--1.26.sql (version 1.26)
-- ===========================================================================
-- 1.26: provider-origin attribution counters (spec 15 section 6.3a step 1).
-- Backend-local logical operation and byte counters for StorageIo.
-- Bounded streams count attempts and consumed bytes. REST catalog calls
-- bypass StorageIo and need separate measurement.
-- Use an independent recorder for HTTP attempts. For a serial statement,
-- reset before execution and read the counters afterward in the same backend.

CREATE TYPE lakehouse.origin_stats AS (
	head_gets bigint,
	whole_gets bigint,
	whole_bytes bigint,
	range_gets bigint,
	range_bytes bigint,
	stream_gets bigint,
	stream_bytes bigint
);

CREATE FUNCTION lakehouse.origin_stats()
RETURNS lakehouse.origin_stats
AS 'MODULE_PATHNAME', 'pg_lakehouse_origin_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.origin_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_origin_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

-- ===========================================================================
-- from lakehouse--1.26--1.27.sql (version 1.27)
-- ===========================================================================
-- 1.27: opt-in read timing diagnostics. Times are inclusive nanoseconds.
CREATE TYPE lakehouse.read_profile AS (
	scan_open_ns bigint,
	catalog_ns bigint,
	manifest_plan_ns bigint,
	delete_plan_ns bigint,
	task_open_ns bigint,
	batch_ns bigint,
	head_ns bigint,
	whole_headers_ns bigint,
	whole_body_ns bigint,
	range_headers_ns bigint,
	range_body_ns bigint,
	stream_headers_ns bigint,
	stream_body_ns bigint,
	slot_fill_ns bigint,
	slot_rows bigint
);

CREATE FUNCTION lakehouse.read_profile(reset boolean DEFAULT false)
RETURNS lakehouse.read_profile
AS 'MODULE_PATHNAME', 'pg_lakehouse_read_profile'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.read_profile(boolean) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.27--1.28.sql (version 1.28)
-- ===========================================================================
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

-- ===========================================================================
-- from lakehouse--1.28--1.29.sql (version 1.29)
-- ===========================================================================
-- Opt-in shadow diagnostics. The helper consumes caller-supplied numbers only.
CREATE FUNCTION lakehouse.shadow_integer_join_sample(text)
RETURNS double precision
AS 'MODULE_PATHNAME', 'pg_lakehouse_shadow_integer_join'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

-- Use only column statistics visible to the caller through PostgreSQL's
-- security-barrier view. The operator supplies the authorized build domain.
CREATE FUNCTION lakehouse.shadow_integer_join_rows(
    fact regclass, key_column name, build_keys bigint[])
RETURNS double precision
LANGUAGE SQL STABLE STRICT SECURITY INVOKER PARALLEL SAFE
BEGIN ATOMIC
    SELECT CASE WHEN a.atttypid IN ('pg_catalog.int2'::pg_catalog.regtype,
                                    'pg_catalog.int4'::pg_catalog.regtype,
                                    'pg_catalog.int8'::pg_catalog.regtype)
                     AND pg_catalog.cardinality(build_keys) <= 4096
                     AND coalesce(pg_catalog.array_ndims(build_keys), 1) = 1
                THEN lakehouse.shadow_integer_join_sample(pg_catalog.json_build_object(
                     'fact_rows', c.reltuples::double precision,
                     'null_fraction', s.null_frac,
                     'common_keys', coalesce(s.most_common_vals::text::bigint[], '{}'::bigint[]),
                     'common_frequencies', coalesce(s.most_common_freqs, '{}'::real[]),
                     'histogram', coalesce(s.histogram_bounds::text::bigint[], '{}'::bigint[]),
                     'build_keys', build_keys)::text)
           END
      FROM pg_catalog.pg_class AS c
      JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
      JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
      JOIN pg_catalog.pg_stats AS s ON s.schemaname = n.nspname AND s.tablename = c.relname
                                   AND s.attname = a.attname AND NOT s.inherited
     WHERE c.oid = fact AND NOT c.relhassubclass AND a.attname = key_column AND a.attnum > 0 AND NOT a.attisdropped;
END;

-- Align executor totals with the planner's per-loop estimate. A node that
-- never ran has unknown actual cardinality. Older events carry no plan rows.
CREATE FUNCTION lakehouse.shadow_plan_nodes(event jsonb)
RETURNS TABLE (node_id integer, kind text, outer_node integer, inner_node integer,
               estimated_rows_per_loop double precision, actual_rows_per_loop double precision,
               actual_loops double precision)
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
BEGIN ATOMIC
    SELECT n.node, n.kind, n.outer_node, n.inner_node, n.estimated_rows_per_loop,
           n.actual_rows / nullif(n.actual_loops, 0), n.actual_loops
      FROM pg_catalog.jsonb_to_recordset(
           CASE WHEN event @> '{"v":1,"coverage":{"parallel_plan":false},"plan_rows_truncated":false}'::jsonb
                  AND pg_catalog.jsonb_typeof(event->'plan_rows') = 'array'
                THEN event->'plan_rows' ELSE '[]'::jsonb END)
           AS n(node integer, kind text, outer_node integer, inner_node integer,
                estimated_rows_per_loop double precision, actual_rows double precision,
                actual_loops double precision);
END;

-- The host supplies a certified single-pass scope and bounded samples.
CREATE FUNCTION lakehouse.shadow_full_pass_io(
    history text, OUT matching_samples integer, OUT logical_requests bigint, OUT body_bytes bigint)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_lakehouse_shadow_full_pass'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

-- ===========================================================================
-- from lakehouse--1.29--1.30.sql (version 1.30)
-- ===========================================================================
-- 1.30: publisher scope. The publisher background worker drains only the
-- tables that opted in with WITH (auto_publish = on); nothing is handed to the
-- worker by default. Manual lakehouse.publish_staged(relclass) and
-- lakehouse.publish_table(relclass) never consult the option.
--
-- Operator-visible form of the worker's discovery predicate (spec 15 section 4.1):
-- true when the worker may drain this table on its own cycle. NULL, a relid
-- without a lakehouse relation in this database, or a table without the option
-- reads false. Same predicate the worker applies, so a fixture can pin the
-- scope without waiting on a publish cycle.
CREATE FUNCTION lakehouse.table_auto_publish(target regclass)
RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_lakehouse_table_auto_publish'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.table_auto_publish(regclass) IS
    'true when the publisher worker may drain this table on its own cycle (WITH (auto_publish = on)); manual publish_staged never consults it';

-- ===========================================================================
-- from lakehouse--1.30--1.31.sql (version 1.31)
-- ===========================================================================
-- 1.31: the reader request ledger (specs/lakehouse/23-reader-reuse.md section 2).
-- The catalog requests the client sends, by purpose and per backend,
-- counted once the exchange completes whatever its status; a same-origin
-- redirect the client follows is one request, and token-endpoint and commit
-- requests are not counted. Object-store operations stay in
-- lakehouse.origin_stats(). jsonb so a later counter needs no type change.
-- An operator diagnostic: reset before a statement and read after it in the
-- same backend.

CREATE FUNCTION lakehouse.request_stats()
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_request_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.request_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_request_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.request_stats() FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.request_stats_reset() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.31--1.32.sql (version 1.32)
-- ===========================================================================
-- 1.32: the ledger identity (spec 15 section 4.3.1). A legacy publish's operation
-- marker names the ledger it came from, and reconciliation and overlap only
-- consider carriers of the same ledger, because segment ids are ledger-local
-- (every database's identity sequence starts at 1). The identity must be
-- distinct per database and stable for the ledger's life.
--
-- It is a random 60-bit integer held by a SEQUENCE, minted here, because the
-- identity must exist before the first publish (a publish that aborts, as an
-- unknown outcome does, would roll back anything minted in its own
-- transaction) and must survive what the ledger survives: pg_upgrade copies
-- or re-sets it, and pg_dump carries a configuration sequence as setval,
-- landing on the ledger's own value over the fresh one minted here. A row
-- in a table fails both ways (rolled back with the first publish, or made
-- here and colliding with the copied row on restore).
CREATE SEQUENCE lakehouse.ledger_identity_seq;
SELECT pg_catalog.setval('lakehouse.ledger_identity_seq',
    ('x' || substr(replace(pg_catalog.gen_random_uuid()::text, '-', ''), 1, 15))::bit(60)::bigint,
    true);
SELECT pg_catalog.pg_extension_config_dump('lakehouse.ledger_identity_seq', '');
REVOKE ALL ON lakehouse.ledger_identity_seq FROM PUBLIC;

-- The only door to the identity: the sequence's current value. SECURITY
-- DEFINER so a role that may publish needs no privilege on the sequence;
-- search_path pinned.
CREATE FUNCTION lakehouse.ledger_identity()
RETURNS bigint
LANGUAGE sql STABLE
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $fn$
    SELECT last_value FROM lakehouse.ledger_identity_seq;
$fn$;
COMMENT ON FUNCTION lakehouse.ledger_identity() IS
    'the identity this database stamps on every legacy publish carrier (spec 15 section 4.3.1): minted by the extension script, carried by pg_upgrade and dump/restore';

-- A fork of a database (template copy, restore beside its source) carries
-- the source's identity: right for a migration, wrong for a fork that will
-- publish to the SAME remote table while the source lives. Rotate the
-- fork's before it publishes.
CREATE FUNCTION lakehouse.ledger_identity_rotate()
RETURNS bigint
LANGUAGE sql VOLATILE
SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $fn$
    SELECT pg_catalog.setval('lakehouse.ledger_identity_seq',
        ('x' || substr(replace(pg_catalog.gen_random_uuid()::text, '-', ''), 1, 15))::bit(60)::bigint,
        true);
$fn$;
COMMENT ON FUNCTION lakehouse.ledger_identity_rotate() IS
    'mints a new ledger identity for this database (spec 15 section 4.3.1): for a FORK of a database that will publish to the same remote table as its source; open publishes must be drained first';
REVOKE ALL ON FUNCTION lakehouse.ledger_identity_rotate() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.32--1.33.sql (version 1.33)
-- ===========================================================================
-- 1.33: legacy segments beside bound relations (spec 15 section 4.3.2, #201).
-- A bound reader certifies what it reads against publication_claims /
-- publication_attempts; a legacy segment has no row there. Two rules close
-- the gaps that asymmetry left, and the publisher itself refuses a legacy
-- publish into a table a certified transport writes to (0A000; in C).

-- The publisher worker's discovery predicate for one table: unpublished
-- legacy rows, not under bound capture, opted in with WITH (auto_publish = on).
-- The worker's own rule, so a test can pin the exclusion of bound relations
-- without a worker cycle. NULL, or a relid without a lakehouse relation in
-- this database, reads false.
CREATE FUNCTION lakehouse.legacy_publish_pending(target regclass)
RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_lakehouse_legacy_publish_pending'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.legacy_publish_pending(regclass) IS
    'true when the publisher worker''s discovery would select the table: unpublished legacy rows, not under bound capture, WITH (auto_publish = on) (spec 15 section 4.3.2)';

-- A dump or a physical copy can put legacy rows (authority_id IS NULL) back
-- into the ledger of a relation that is capture-bound. No reader can see
-- them (a bound relation always takes the managed cut, whose overlay is
-- bound rows only) and no publisher can publish them (0A000): the rows are
-- stranded accounting. This deletes them -- published or not, by exact
-- relation -- and reports each one. Data a published legacy row already put
-- in a carrier stays in the table's history: the tool removes local
-- accounting only. An explicit exception to "Published is the only state
-- under which a segment may be deleted" (spec 15 section 4.3): it deletes rows that
-- are invisible to every reader of a bound relation. Operator-invoked, never
-- automatic. Returns the number of ledger rows deleted.
CREATE FUNCTION lakehouse.ledger_drop_legacy_segments(target regclass)
RETURNS bigint
LANGUAGE plpgsql VOLATILE
SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
DECLARE
    rel alias for target;
    legacy record;
    deleted bigint := 0;
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'lakehouse.ledger_drop_legacy_segments requires a relation'
            USING ERRCODE = '22023';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM lakehouse.managed_capture_state
                   WHERE relid OPERATOR(pg_catalog.=) rel::oid) THEN
        RAISE EXCEPTION 'lakehouse.ledger_drop_legacy_segments: % is not under bound capture; its legacy segments publish with lakehouse.publish_staged', target
            USING ERRCODE = '55000';
    END IF;
    IF NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = SESSION_USER)
       AND (SELECT relowner FROM pg_catalog.pg_class WHERE oid = rel::oid)
           <> (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = SESSION_USER) THEN
        RAISE EXCEPTION 'must be owner of relation %', target USING ERRCODE = '42501';
    END IF;
    FOR legacy IN
        SELECT seg_id, published FROM lakehouse.lakehouse_delta_segments
        WHERE relid OPERATOR(pg_catalog.=) rel::oid AND authority_id IS NULL
        ORDER BY seg_id
    LOOP
        DELETE FROM lakehouse.lakehouse_delta_segments
        WHERE seg_id OPERATOR(pg_catalog.=) legacy.seg_id;
        RAISE NOTICE 'lakehouse.ledger_drop_legacy_segments: dropped legacy segment % of % (was published: %)',
            legacy.seg_id, target, legacy.published;
        deleted := deleted + 1;
    END LOOP;
    RETURN deleted;
END
$fn$;
COMMENT ON FUNCTION lakehouse.ledger_drop_legacy_segments(regclass) IS
    'deletes every legacy ledger row (authority_id IS NULL) of a capture-bound relation, published or not -- rows no reader can see (spec 15 section 4.3.2, #201); data already published stays in the table''s history. Returns the rows deleted.';
REVOKE ALL ON FUNCTION lakehouse.ledger_drop_legacy_segments(regclass) FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.33--1.34.sql (version 1.34)
-- ===========================================================================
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

-- ===========================================================================
-- from lakehouse--1.34--1.35.sql (version 1.35)
-- ===========================================================================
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

-- ===========================================================================
-- from lakehouse--1.35--1.36.sql (version 1.36)
-- ===========================================================================
-- 1.36: instance-wide DSM provider-origin storage counters across all backends
-- and Gather parallel workers (spec 22 follow-up / spec 23 section 2).
-- Per-backend lakehouse.origin_stats() undercounts parallel workers because
-- workers run in separate processes; server_origin_stats() sums monotonic
-- StorageIo lifetime deltas flushed into a named DSM segment on scan end,
-- statement end, worker/backend exit, and before each snapshot or reset.

CREATE FUNCTION lakehouse.server_origin_stats()
RETURNS lakehouse.origin_stats
AS 'MODULE_PATHNAME', 'pg_lakehouse_server_origin_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.server_origin_stats_reset()
RETURNS void
AS 'MODULE_PATHNAME', 'pg_lakehouse_server_origin_stats_reset'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.server_origin_stats() FROM PUBLIC;
REVOKE ALL ON FUNCTION lakehouse.server_origin_stats_reset() FROM PUBLIC;

-- ===========================================================================
-- from lakehouse--1.36--1.37.sql (version 1.37)
-- ===========================================================================
-- 1.37: the dynamic planner statistics provider (spec 19 section 6.5, stats
-- tiering). lakehouse.stats_source selects where a lakehouse foreign table's
-- planner statistics come from: 'recorded' (pg_statistic as ANALYZE wrote it,
-- no request while planning) or 'dynamic' (the snapshot's manifest metrics,
-- falling back to recorded statistics for what they cannot supply).
-- The GUC is defined by the library itself.

-- What the provider sees for one foreign table: a row per attribute whose
-- field reported manifest metrics, with the bounds rendered through the
-- attribute's own output function.
-- SECURITY: like lakehouse.scan_files it reaches the table's origin with the
-- caller's options, so EXECUTE is revoked from PUBLIC.
CREATE FUNCTION lakehouse.column_stats_view(
    relid regclass)
RETURNS TABLE(attname text, atttypid oid, type_code int,
              record_count bigint, null_count bigint, value_count bigint,
              files bigint, files_with_counts bigint,
              files_with_null_counts bigint, files_with_bounds bigint,
              lower_bound text, upper_bound text)
AS 'MODULE_PATHNAME', 'pg_lakehouse_column_stats_view'
LANGUAGE C VOLATILE STRICT;

REVOKE EXECUTE ON FUNCTION lakehouse.column_stats_view(regclass) FROM PUBLIC;

COMMENT ON FUNCTION lakehouse.column_stats_view(regclass) IS
'manifest metrics of a lakehouse foreign table''s current snapshot, per attribute: what dynamic planner statistics are made of';

-- ===========================================================================
-- from lakehouse--1.37--1.38.sql (version 1.38)
-- ===========================================================================
-- Module 03, "adopt the published base" (2026-12-10): a staged table reads
-- the published base its base row names, so one attached to an existing
-- remote table -- or re-attached after a logical restore -- reads nothing
-- until it publishes a row of its own. This adopts the remote table's head
-- as that base (the relation's base row) and returns the snapshot. For the table's owner; refused while
-- the table has unpublished staged rows (lakehouse.publish_table moves the
-- base itself), for a table with a time-travel pin, and while the table's
-- history carries a snapshot published from this database's ledger
-- identity -- after a logical restore the ledger's segment ids start
-- again under the carried identity, and the next publish would reconcile
-- against it: rotate the identity first (spec 15 section 4.3.1).
CREATE FUNCTION lakehouse.adopt_base(target regclass)
RETURNS bigint
AS 'MODULE_PATHNAME', 'pg_lakehouse_adopt_base'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.adopt_base(regclass) IS
    'adopt the remote table''s head as a staged table''s published base (module 03): the table reads its published rows without a publish of its own; for the owner; refused with unpublished staged rows, for a pinned table, and while the table''s history carries a segment of this database''s ledger ahead of its highest segment id, the sign of a ledger restored without a rotation (rotate it first)';

-- The published base of a staged table is managed_tables.base_snapshot_id:
-- the snapshot its scans pin (the publisher sets it at the end of every
-- publish, lakehouse.adopt_base to the adopted head, a truncate re-points
-- it with the published rows). An explicit pointer and not a rule over the
-- ledger's published segments: segment ids are minted at staging and need
-- not commit in order, and snapshot ids are not ordered across engines
-- (this stack's legacy publish mints them from the clock, the bound
-- transports and other engines at random). NULL (a relation published
-- before this version and not since, a hand-written ledger) keeps the
-- pre-1.38 rule: the numerically largest published snapshot id, which is
-- right while every id came from this stack's clock. The upgrade gives
-- every relation that had published its pointer by that rule.
ALTER TABLE lakehouse.managed_tables ADD COLUMN base_snapshot_id bigint;
UPDATE lakehouse.managed_tables m
   SET base_snapshot_id = b.base
  FROM (SELECT relid, max(published_snapshot_id) AS base
          FROM lakehouse.lakehouse_delta_segments
         WHERE published AND authority_id IS NULL
         GROUP BY relid) b
 WHERE b.relid = m.relid;
COMMENT ON COLUMN lakehouse.managed_tables.base_snapshot_id IS
    'the published base a staged scan pins: the relation''s newest published snapshot (extension 1.38); NULL keeps the largest published snapshot id';

-- The highest segment id this database's ledger has produced (0 when none).
-- The identity sequence of lakehouse_delta_segments is not carried by a
-- logical dump, so a restored database's ids start again below the ones its
-- earlier publishes left in the tables' histories: a carrier of this
-- ledger's identity ahead of this value marks a restored ledger.
CREATE FUNCTION lakehouse.ledger_max_segment() RETURNS bigint
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    seq text;
    high bigint;
BEGIN
    SELECT pg_catalog.pg_get_serial_sequence('lakehouse.lakehouse_delta_segments', 'seg_id') INTO seq;
    EXECUTE pg_catalog.format('SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END FROM %s', seq)
        INTO high;
    RETURN high;
END $$;
COMMENT ON FUNCTION lakehouse.ledger_max_segment() IS
    'the highest segment id this database''s ledger has produced (0 when none): a carrier of the ledger identity ahead of it in a table''s history marks a ledger restored without a rotation';

-- ===========================================================================
-- from lakehouse--1.38--1.39.sql (version 1.39)
-- ===========================================================================
-- Module 03, "the table identity travels with the table" (2026-12-10): a
-- managed table's identity is a row of managed_tables keyed by the table's
-- OID, which a logical dump does not carry, so a restore refused the table's
-- rows and the identity was re-made by hand. This table keeps the same facts
-- keyed by NAME, in a configuration table pg_dump carries, and
-- lakehouse.reattach_dumped_tables() rebuilds the attach rows from it after a
-- restore. Names are kept current by attach_table, the drop collector and the
-- DDL hook (RENAME, SET SCHEMA, a renamed schema). A temporary table takes no
-- record: its namespace is gone with the session, while a record would travel
-- in every dump of the database and name a table no restore brings back.
-- Heap whatever the session's default access method: an upgrade can run
-- where default_table_access_method = lakehouse, and a managed table
-- refuses this primary key (managed-v3-delete-guard-check pins it).
CREATE TABLE lakehouse.managed_table_attachments (
    schema_name  text NOT NULL,
    table_name   text NOT NULL,
    identity     text NOT NULL,
    server_name  text,
    PRIMARY KEY (schema_name, table_name)
) USING heap;

-- Every table attached before this version.
INSERT INTO lakehouse.managed_table_attachments
    (schema_name, table_name, identity, server_name)
SELECT n.nspname, c.relname, m.identity, s.srvname
  FROM lakehouse.managed_tables m
  JOIN pg_catalog.pg_class c ON c.oid = m.relid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_catalog.pg_foreign_server s ON s.oid = m.serverid
 WHERE c.relpersistence <> 't'
ON CONFLICT DO NOTHING;

SELECT pg_catalog.pg_extension_config_dump('lakehouse.managed_table_attachments', '');

COMMENT ON TABLE lakehouse.managed_table_attachments IS
    'the managed tables'' identities by name (module 03): what pg_dump carries of an attach row, for lakehouse.reattach_dumped_tables() after a restore';
REVOKE ALL ON lakehouse.managed_table_attachments FROM PUBLIC;

CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    srv oid;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid INTO srv FROM pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03). The names are
    -- the catalog's: a regclass renders a table off the search path
    -- schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    -- A temporary table leaves no record (a temporary table is in the
    -- session's own namespace, and no table of it comes back with a dump).
    SELECT n.nspname, c.relname, n.oid = pg_catalog.pg_my_temp_schema()
      INTO schema, name, is_temp
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    IF NOT is_temp THEN
        INSERT INTO lakehouse.managed_table_attachments
            (schema_name, table_name, identity, server_name)
        VALUES (schema, name, identity, server::text)
        ON CONFLICT (schema_name, table_name) DO UPDATE
        SET identity = EXCLUDED.identity,
            server_name = EXCLUDED.server_name;
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name (managed_table_attachments, which pg_dump carries)';

-- The drop collector takes the by-name record with the attach row.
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
    DELETE FROM lakehouse.managed_table_attachments
    WHERE (schema_name, table_name) IN (
        SELECT schema_name, object_name FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table');
END $$;
COMMENT ON FUNCTION lakehouse.managed_tables_drop_gc() IS
    'sql_drop event trigger: a dropped managed table loses its attach row, its by-name record, its capture state, its v3 tombstones and its legacy ledger rows (spec 22, #199 reviews; module 03)';

CREATE FUNCTION lakehouse.reattach_dumped_tables(server text DEFAULT NULL)
RETURNS integer
AS 'MODULE_PATHNAME', 'pg_lakehouse_reattach_dumped_tables'
LANGUAGE C VOLATILE;
COMMENT ON FUNCTION lakehouse.reattach_dumped_tables(text) IS
    'after a logical restore (module 03): rebuild every managed table''s attach row from the by-name record pg_dump carried, for the tables the caller owns; returns how many. Rotates the ledger identity when the ledger has produced no segment (a restored database publishes as a new ledger). A NULL server keeps each record''s server; a name overrides it';

-- ===========================================================================
-- from lakehouse--1.39--1.40.sql (version 1.40)
-- ===========================================================================
-- Follow-ups of the #247 reviews (module 03, "the table identity travels
-- with the table").
--
-- A dropped schema takes the records that name it, as a dropped table takes
-- its own. A record is a table's, and no table of a dropped schema is left: a
-- stale one under that name would warn at every reattach_dumped_tables().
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
    DELETE FROM lakehouse.managed_table_attachments
    WHERE (schema_name, table_name) IN (
        SELECT schema_name, object_name FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'table')
       OR schema_name IN (
        SELECT object_name FROM pg_event_trigger_dropped_objects()
        WHERE object_type = 'schema');
END $$;
COMMENT ON FUNCTION lakehouse.managed_tables_drop_gc() IS
    'sql_drop event trigger: a dropped managed table loses its attach row, its by-name record, its capture state, its v3 tombstones and its legacy ledger rows, and a dropped schema the records that name it (spec 22, #199 reviews; module 03)';

-- The record keeps the server's catalog name. The lookup takes a name, so an
-- argument longer than one was cut to it there; the record holds what the
-- lookup found, and reattach_dumped_tables() finds the same server again.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03). The names are
    -- the catalog's: a regclass renders a table off the search path
    -- schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    -- A temporary table leaves no record (a temporary table is in the
    -- session's own namespace, and no table of it comes back with a dump).
    SELECT n.nspname, c.relname, n.oid = pg_catalog.pg_my_temp_schema()
      INTO schema, name, is_temp
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    IF NOT is_temp THEN
        INSERT INTO lakehouse.managed_table_attachments
            (schema_name, table_name, identity, server_name)
        VALUES (schema, name, identity, srvname)
        ON CONFLICT (schema_name, table_name) DO UPDATE
        SET identity = EXCLUDED.identity,
            server_name = EXCLUDED.server_name;
    END IF;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries)';

-- ===========================================================================
-- from lakehouse--1.40--1.41.sql (version 1.41)
-- ===========================================================================
-- Extension-script hygiene, from the reviews of #247 and #257.
--
-- attach_table refuses a temporary table. An identity is a row keyed by the
-- table's OID and the rows staged for it, and none of that ends with the
-- session that created a temporary table: after it, the attach row and the
-- staged rows stayed in the catalog, naming a relation that no longer
-- exists. The test is the relation's own persistence, the codebase's
-- (relpersistence), not its namespace: another session's temporary table
-- named by its pg_temp_N schema, and a temporary table's toast relation,
-- are temporary alike. This function gives a temporary table no identity;
-- an identity named in WITH options is read by the writer, not here.
--
-- The function reads the catalog under a fixed search_path: it named
-- pg_foreign_server unqualified, under the caller's.
--
-- The older scripts' tables are declared heap in this version of the tree
-- (not by this file: a script runs once per database), so an install or an
-- upgrade names their access method whatever the session's default.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
BEGIN
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_catalog.pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    -- The names are the catalog's: a regclass renders a table off the search
    -- path schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    SELECT n.nspname, c.relname, c.relpersistence = 't'
      INTO schema, name, is_temp
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    -- the caller's regclass may name a relation dropped since: refused by
    -- its OID, with nothing written
    IF NOT FOUND THEN
        RAISE EXCEPTION 'relation with OID % does not exist', target
            USING ERRCODE = '42P01';
    END IF;
    IF is_temp THEN
        RAISE EXCEPTION 'a temporary table cannot take a lakehouse identity'
            USING ERRCODE = '0A000',
                  DETAIL = 'An identity is a row keyed by the table''s OID and the rows staged for it, and a temporary table ends with its session.',
                  HINT = 'Create the table as a regular table.';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03)
    INSERT INTO lakehouse.managed_table_attachments
        (schema_name, table_name, identity, server_name)
    VALUES (schema, name, identity, srvname)
    ON CONFLICT (schema_name, table_name) DO UPDATE
    SET identity = EXCLUDED.identity,
        server_name = EXCLUDED.server_name;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table is refused';

-- ===========================================================================
-- from lakehouse--1.41--1.42.sql (version 1.42)
-- ===========================================================================
-- Identity admission (module 03), from the reviews of #260.
--
-- A temporary table takes no identity from the writer either: an identity
-- named in WITH options is read there, and the rows staged through it
-- outlived the session that owned the table (the binary of this version
-- refuses them, at the first write).
--
-- attach_table gives an identity to a table only: a view, an index and a
-- toast relation were accepted, leaving an attach row keyed to a relation
-- that is not a table. And it names its refusals by SQLSTATE: a NULL target
-- is an invalid argument, a relation that is not a table the wrong object.
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
    kind "char";
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_catalog.pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    -- The names are the catalog's: a regclass renders a table off the search
    -- path schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    SELECT n.nspname, c.relname, c.relpersistence = 't', c.relkind
      INTO schema, name, is_temp, kind
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    -- the caller's regclass may name a relation dropped since: refused by
    -- its OID, with nothing written
    IF NOT FOUND THEN
        RAISE EXCEPTION 'relation with OID % does not exist', target
            USING ERRCODE = '42P01';
    END IF;
    IF is_temp THEN
        RAISE EXCEPTION 'a temporary table cannot take a lakehouse identity'
            USING ERRCODE = '0A000',
                  DETAIL = 'An identity is a row keyed by the table''s OID and the rows staged for it, and a temporary table ends with its session.',
                  HINT = 'Create the table as a regular table.';
    END IF;
    IF kind NOT IN ('r', 'p') THEN
        RAISE EXCEPTION 'a relation of kind "%" cannot take a lakehouse identity', kind
            USING ERRCODE = '42809',
                  DETAIL = 'An identity belongs to a table: relation kind "r", or "p" for a partitioned one.',
                  HINT = 'Name the table the relation belongs to.';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03)
    INSERT INTO lakehouse.managed_table_attachments
        (schema_name, table_name, identity, server_name)
    VALUES (schema, name, identity, srvname)
    ON CONFLICT (schema_name, table_name) DO UPDATE
    SET identity = EXCLUDED.identity,
        server_name = EXCLUDED.server_name;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table, and a relation that is not a table, are refused';

-- ===========================================================================
-- from lakehouse--1.42--1.43.sql (version 1.43)
-- ===========================================================================
-- Identity admission (module 03), from the review of #263.
--
-- attach_table names its argument refusals. A NULL identity failed on the
-- attach row's own constraint (a message about an internal table, nothing
-- written), and a NULL server was reported as a server that does not exist
-- named "<NULL>".
CREATE OR REPLACE FUNCTION lakehouse.attach_table(target regclass,
                                       identity text,
                                       server text)
RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE
    srv oid;
    srvname text;
    schema text;
    name text;
    is_temp boolean;
    kind "char";
BEGIN
    IF target IS NULL THEN
        RAISE EXCEPTION 'a table must be named'
            USING ERRCODE = '22023';
    END IF;
    IF identity IS NULL THEN
        RAISE EXCEPTION 'an identity must be named'
            USING ERRCODE = '22023';
    END IF;
    IF server IS NULL THEN
        RAISE EXCEPTION 'a server must be named'
            USING ERRCODE = '22023';
    END IF;
    SELECT s.oid, s.srvname::text INTO srv, srvname FROM pg_catalog.pg_foreign_server s
    WHERE s.srvname = server::name;
    IF srv IS NULL THEN
        RAISE EXCEPTION 'server "%" does not exist', server
            USING ERRCODE = '42704';
    END IF;
    -- The names are the catalog's: a regclass renders a table off the search
    -- path schema-qualified, and a name that needs quoting quoted, and the
    -- record must find the table after a restore by its stored name.
    SELECT n.nspname, c.relname, c.relpersistence = 't', c.relkind
      INTO schema, name, is_temp, kind
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE c.oid = target;
    -- the caller's regclass may name a relation dropped since: refused by
    -- its OID, with nothing written
    IF NOT FOUND THEN
        RAISE EXCEPTION 'relation with OID % does not exist', target
            USING ERRCODE = '42P01';
    END IF;
    IF is_temp THEN
        RAISE EXCEPTION 'a temporary table cannot take a lakehouse identity'
            USING ERRCODE = '0A000',
                  DETAIL = 'An identity is a row keyed by the table''s OID and the rows staged for it, and a temporary table ends with its session.',
                  HINT = 'Create the table as a regular table.';
    END IF;
    IF kind NOT IN ('r', 'p') THEN
        RAISE EXCEPTION 'a relation of kind "%" cannot take a lakehouse identity', kind
            USING ERRCODE = '42809',
                  DETAIL = 'An identity belongs to a table: relation kind "r", or "p" for a partitioned one.',
                  HINT = 'Name the table the relation belongs to.';
    END IF;
    INSERT INTO lakehouse.managed_tables AS mt
        (relid, identity, serverid, snapshot_id)
    VALUES (target, identity, srv, NULL)
    ON CONFLICT (relid) DO UPDATE
    SET identity = EXCLUDED.identity,
        serverid = EXCLUDED.serverid,
        snapshot_id = EXCLUDED.snapshot_id;
    -- the same facts by name, for a logical dump (module 03)
    INSERT INTO lakehouse.managed_table_attachments
        (schema_name, table_name, identity, server_name)
    VALUES (schema, name, identity, srvname)
    ON CONFLICT (schema_name, table_name) DO UPDATE
    SET identity = EXCLUDED.identity,
        server_name = EXCLUDED.server_name;
END $$;
COMMENT ON FUNCTION lakehouse.attach_table(regclass, text, text) IS
    'attach a managed table to a remote table through an FDW server; the identity is recorded by OID (managed_tables) and by name with the server''s catalog name (managed_table_attachments, which pg_dump carries); a temporary table, and a relation that is not a table, are refused';

-- ===========================================================================
-- from lakehouse--1.43--1.44.sql (version 1.44)
-- ===========================================================================
-- Also installed as the stock 1.1-fdw to 1.2-fdw update.
CREATE FUNCTION lakehouse.data_files(relation regclass, snapshot_id bigint DEFAULT NULL)
RETURNS TABLE(snapshot_id_resolved bigint, file_path text, record_count bigint,
              file_size_in_bytes bigint)
AS 'MODULE_PATHNAME', 'pg_lakehouse_data_files'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

CREATE FUNCTION lakehouse.table_health(relation regclass, snapshot_id bigint DEFAULT NULL)
RETURNS TABLE(snapshot_id_resolved bigint, target_bytes bigint, file_count bigint,
              total_bytes numeric, small_files bigint, small_file_ratio numeric)
AS 'MODULE_PATHNAME', 'pg_lakehouse_table_health'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

REVOKE EXECUTE ON FUNCTION lakehouse.data_files(regclass,bigint),
    lakehouse.table_health(regclass,bigint) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.data_files(regclass,bigint) IS
    'Live data files at the selected Iceberg snapshot. Record counts precede delete application and exclude local overlays.';
COMMENT ON FUNCTION lakehouse.table_health(regclass,bigint) IS
    'Snapshot file counts and bytes. A small file occupies strictly less than a quarter of the configured target.';

-- ===========================================================================
-- from lakehouse--1.44--1.45.sql (version 1.45)
-- ===========================================================================
-- Also installed as the stock 1.2-fdw to 1.3-fdw update.
CREATE FUNCTION lakehouse.rewrite_data_files(
    relation regclass, snapshot_id bigint, target_size text DEFAULT NULL,
    min_input_files integer DEFAULT 3, min_input_bytes bigint DEFAULT 0,
    max_input_file_bytes bigint DEFAULT NULL, strategy text DEFAULT 'binpack',
    dry_run boolean DEFAULT true, exact boolean DEFAULT false)
RETURNS TABLE(operation_id text, source_snapshot bigint, new_snapshot bigint,
              files_in bigint, bytes_in numeric, files_out bigint, bytes_out numeric,
              output_is_estimate boolean, status text)
AS 'MODULE_PATHNAME', 'pg_lakehouse_rewrite_data_files'
LANGUAGE C VOLATILE SECURITY INVOKER PARALLEL UNSAFE
SET search_path = pg_catalog, pg_temp;

REVOKE EXECUTE ON FUNCTION lakehouse.rewrite_data_files(
    regclass,bigint,text,integer,bigint,bigint,text,boolean,boolean) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.rewrite_data_files(
    regclass,bigint,text,integer,bigint,bigint,text,boolean,boolean) IS
    'Plan or execute a pinned Iceberg binpack as owner. Invoke in a standalone SELECT. Defaults to a metadata dry run.';

-- ===========================================================================
-- from lakehouse--1.45--1.46.sql (version 1.46)
-- ===========================================================================
-- Monotonic logical range delivery, separate from provider origin operations.
CREATE FUNCTION lakehouse.cache_delivery_stats(server_wide boolean DEFAULT false)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_delivery_stats'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.cache_delivery_stats(boolean) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.cache_delivery_stats(boolean) IS
'Range delivery v1. False covers this backend, true includes all backends since server initialization. Difference snapshots on an isolated instance.';

-- ===========================================================================
-- from lakehouse--1.46--1.47.sql (version 1.47)
-- ===========================================================================
-- Explicit maintenance for UUID-bound foreign tables with a fixed snapshot.
CREATE FUNCTION lakehouse.refresh_distinct(target regclass, key_columns text[], max_file_mib integer)
RETURNS TABLE(column_name text, snapshot_id bigint, files_read bigint, live_rows bigint,
              nonnull_rows bigint, distinct_estimate bigint, exact boolean)
AS 'MODULE_PATHNAME', 'pg_lakehouse_refresh_distinct'
LANGUAGE C STRICT VOLATILE SECURITY INVOKER PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) FROM PUBLIC;
COMMENT ON FUNCTION lakehouse.refresh_distinct(regclass, text[], integer) IS
'After ANALYZE, refresh distinct estimates for 1 to 8 integer keys over every live row of a UUID-pinned foreign table. The size limit covers all active data files in MiB. A later ANALYZE replaces these estimates.';

-- ===========================================================================
-- from lakehouse--1.47--1.48.sql (version 1.48)
-- ===========================================================================
-- ---------------------------------------------------------------------------
-- Memory plan M0 (specs/lakehouse/modules/21a-instance-ranges.md): tracked
-- memory of this backend's caches as one jsonb document -- the block cache,
-- the metadata store, the private range cache and its private spool -- with
-- charged bytes, entries and the cumulative copies, evictions, releases and
-- rejections. jsonb so a later counter needs no composite-type change.
-- Diagnostics only, never a policy input.
-- ---------------------------------------------------------------------------

CREATE FUNCTION lakehouse.cache_memory_stats()
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_lakehouse_cache_memory_stats'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
-- The document carries the owner's figures, which are shared: like
-- cache_delivery_stats(true), only an explicit grant reaches it.
REVOKE ALL ON FUNCTION lakehouse.cache_memory_stats() FROM PUBLIC;
