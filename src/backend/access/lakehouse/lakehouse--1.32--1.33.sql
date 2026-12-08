-- 1.33: legacy segments beside bound relations (spec 15 §4.3.2, #201).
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
    'true when the publisher worker''s discovery would select the table: unpublished legacy rows, not under bound capture, WITH (auto_publish = on) (spec 15 §4.3.2)';

-- A dump or a physical copy can put legacy rows (authority_id IS NULL) back
-- into the ledger of a relation that is capture-bound. No reader can see
-- them (a bound relation always takes the managed cut, whose overlay is
-- bound rows only) and no publisher can publish them (0A000): the rows are
-- stranded accounting. This deletes them -- published or not, by exact
-- relation -- and reports each one. Data a published legacy row already put
-- in a carrier stays in the table's history: the tool removes local
-- accounting only. An explicit exception to "Published is the only state
-- under which a segment may be deleted" (spec 15 §4.3): it deletes rows that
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
    'deletes every legacy ledger row (authority_id IS NULL) of a capture-bound relation, published or not -- rows no reader can see (spec 15 §4.3.2, #201); data already published stays in the table''s history. Returns the rows deleted.';
REVOKE ALL ON FUNCTION lakehouse.ledger_drop_legacy_segments(regclass) FROM PUBLIC;
