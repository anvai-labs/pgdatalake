-- From 0.3 to 0.4 (2026-12-18): a carrier this ledger stamped is judged
-- member by member, so a cut a lost tail left no longer stops the table.
--
-- 04b, "A lost tail on a bound table", stage 3. Stage 2 stamped every member
-- of a new bound carrier. The dispatcher now reads those stamps: a member
-- the carrier lists with its own digest is already in the lake, so it is
-- adopted there instead of being sent again, and the claim is released for
-- the remainder to be claimed and sent. The carrier gets no attempt and is
-- never certified, because it also holds rows the restore undid: reads stay
-- below it until the table is re-enrolled (stage 4).

\echo Use "ALTER EXTENSION lakehouse UPDATE TO '0.4'" to load this file. \quit

-- The dispatcher calls this, in its own transaction, before it reports an
-- adoption. It acts only for a superuser session or the role an unexpired
-- native send grant names for the claim's binding, as the refusal recorder
-- does, at the owning generation, for a claim
-- with no attempt and no hold; for anyone else it returns false. It takes no
-- lock until it has read that the caller is entitled, so a caller it refuses
-- cannot block the dispatcher. Nothing here is verified, so that check is
-- the adoption's only fence.
--
-- The members named must belong to this claim and still be unpublished.
-- They turn published at the carrier, and the claim is released: its member
-- rows and the claim row go, so the scheduler finds the remainder unclaimed
-- and claims it again. No attempt is written and nothing is verified.
CREATE FUNCTION lakehouse.adopt_carried_members(
    op uuid, generation bigint, snapshot bigint, members bigint[])
RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    claim lakehouse.publication_claims%ROWTYPE;
    locked boolean := false;
    adopted integer;
BEGIN
    -- The adoption is durable, whatever the dispatcher's role sets, before
    -- the dispatcher reports it.
    SET LOCAL synchronous_commit TO local;
    IF snapshot <= 0 OR cardinality(members) NOT BETWEEN 1 AND 256
       OR array_ndims(members) <> 1 OR array_position(members, NULL) IS NOT NULL
       OR (SELECT count(DISTINCT id) FROM unnest(members) id) <> cardinality(members) THEN
        RETURN false;
    END IF;
    LOOP
        -- The first read takes no lock. An entitled caller locks the claim
        -- and reads again what the adoption depends on.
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
           OR claim.refused_snapshot_id IS NOT NULL
           OR EXISTS (SELECT FROM lakehouse.publication_attempts a WHERE a.operation_id = op)
           OR NOT (
               EXISTS (SELECT FROM pg_catalog.pg_roles r
                       WHERE r.rolname = session_user AND r.rolsuper)
               OR EXISTS (
                   SELECT FROM lakehouse.publication_native_send_grants g
                   JOIN pg_catalog.pg_roles r ON r.oid = g.worker_role
                   WHERE g.binding_id = claim.capture_binding_id AND r.rolname = session_user
                     AND g.expires_at > clock_timestamp()));
        IF locked THEN
            UPDATE lakehouse.lakehouse_delta_segments AS segment
               SET published = true, published_snapshot_id = snapshot
              FROM lakehouse.publication_members AS member
             WHERE member.operation_id = op AND member.seg_id = segment.seg_id
               AND segment.seg_id = ANY(members)
               AND segment.relid = claim.relid AND NOT segment.published;
            GET DIAGNOSTICS adopted = ROW_COUNT;
            IF adopted <> cardinality(members) THEN
                RAISE EXCEPTION 'adoption requires unpublished members of this claim'
                    USING ERRCODE = '55000';
            END IF;
            DELETE FROM lakehouse.publication_members WHERE operation_id = op;
            DELETE FROM lakehouse.publication_claims WHERE operation_id = op;
            RETURN true;
        END IF;
        locked := true;
    END LOOP;
    RETURN false;
END $$;

-- Any role may call it, as the refusal recorder: it can only adopt members
-- the dispatcher judged, for a caller the ledger entitles, and a deployment
-- that missed a new grant would otherwise turn every cut carrier into a
-- permission error that adopts nothing.
COMMENT ON FUNCTION lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])
IS 'Adopt the members a carrier of this ledger already holds and release the claim for the remainder';
