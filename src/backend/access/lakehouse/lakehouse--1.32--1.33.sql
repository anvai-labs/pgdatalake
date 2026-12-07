\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.33'" to load this file. \quit

-- Retained object leases for an installed managed cut
-- (specs/lakehouse/modules/retention.md). One row per base object of one
-- cut. object_version is the provider's identity for those bytes and is
-- NULL when the profile cannot prove one; such a lease is bookkeeping and
-- every receipt must call it unproved.
CREATE TABLE lakehouse.managed_read_leases (
    lease_id        uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    table_uuid      uuid NOT NULL,
    pin             bigint NOT NULL CHECK (pin > 0),
    object_key      text NOT NULL,
    object_version  text,
    object_bytes    bigint NOT NULL CHECK (object_bytes >= 0),
    lease_owner     text NOT NULL,
    backend_pid     integer NOT NULL,
    acquired_at     timestamptz NOT NULL DEFAULT now(),
    expires_at      timestamptz NOT NULL,
    CHECK (expires_at > acquired_at)
);

-- One live lease per object per scan: a rescan reuses the installed cut
-- and must not acquire a second lease for the same bytes.
CREATE UNIQUE INDEX managed_read_leases_one_per_object
    ON lakehouse.managed_read_leases (table_uuid, pin, object_key, lease_owner);

CREATE INDEX managed_read_leases_by_expiry
    ON lakehouse.managed_read_leases (expires_at);

CREATE INDEX managed_read_leases_by_table_pin
    ON lakehouse.managed_read_leases (table_uuid, pin, object_key)
    WHERE object_version IS NOT NULL;

REVOKE ALL ON lakehouse.managed_read_leases FROM PUBLIC;

-- Record one leased base object. Returns the existing lease when the same
-- scan already holds it. SECURITY DEFINER: the executor calls this at cut
-- install under the relation's lock, and maintenance reads the table through
-- the views below, so no application role needs table access.
CREATE FUNCTION lakehouse.acquire_managed_read_lease(
    target_table_uuid uuid,
    target_pin bigint,
    target_object_key text,
    target_object_version text,
    target_object_bytes bigint,
    target_lease_owner text,
    horizon_seconds integer)
RETURNS uuid
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    existing uuid;
BEGIN
    IF target_table_uuid IS NULL OR target_pin IS NULL OR target_pin <= 0
       OR target_object_key IS NULL OR target_object_key = ''
       OR target_object_bytes IS NULL OR target_object_bytes < 0
       OR target_lease_owner IS NULL OR target_lease_owner = ''
       OR horizon_seconds IS NULL OR horizon_seconds <= 0 THEN
        RAISE EXCEPTION 'managed read lease requires table, pin, object, owner and horizon'
            USING ERRCODE = '22023';
    END IF;

    SELECT lease_id INTO existing
    FROM lakehouse.managed_read_leases
    WHERE table_uuid = target_table_uuid AND pin = target_pin
      AND object_key = target_object_key AND lease_owner = target_lease_owner;

    IF existing IS NOT NULL THEN
        RETURN existing;
    END IF;

    INSERT INTO lakehouse.managed_read_leases
        (table_uuid, pin, object_key, object_version, object_bytes,
         lease_owner, backend_pid, expires_at)
    VALUES
        (target_table_uuid, target_pin, target_object_key, target_object_version,
         target_object_bytes, target_lease_owner, pg_backend_pid(),
         now() + make_interval(secs => horizon_seconds))
    RETURNING lease_id INTO existing;

    RETURN existing;
END $$;

REVOKE ALL ON FUNCTION lakehouse.acquire_managed_read_lease(
    uuid, bigint, text, text, bigint, text, integer) FROM PUBLIC;

-- Release every lease one scan holds. Called on EndScan and on the executor
-- error path; a second call for the same owner is a no-op.
CREATE FUNCTION lakehouse.release_managed_read_leases(target_lease_owner text)
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    removed integer;
BEGIN
    IF target_lease_owner IS NULL THEN
        RAISE EXCEPTION 'managed read lease release requires an owner'
            USING ERRCODE = '22023';
    END IF;

    DELETE FROM lakehouse.managed_read_leases WHERE lease_owner = target_lease_owner;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END $$;

REVOKE ALL ON FUNCTION lakehouse.release_managed_read_leases(text) FROM PUBLIC;

-- The hold list an expiry or compaction job must consult before removing a
-- published object. A NULL object_version marks an unproved lease.
CREATE VIEW lakehouse.leased_objects AS
SELECT table_uuid, pin, object_key, object_version, object_bytes,
       lease_owner, expires_at, (object_version IS NULL) AS unproved
FROM lakehouse.managed_read_leases;

REVOKE ALL ON lakehouse.leased_objects FROM PUBLIC;

DO $$
BEGIN
    IF to_regprocedure('lakehouse.acquire_managed_read_lease(uuid,bigint,text,text,bigint,text,integer)') IS NULL
       OR to_regprocedure('lakehouse.release_managed_read_leases(text)') IS NULL THEN
        RAISE EXCEPTION 'managed read lease functions were not created';
    END IF;
END $$;
