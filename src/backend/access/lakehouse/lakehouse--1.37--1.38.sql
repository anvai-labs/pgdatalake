\echo Use "ALTER EXTENSION lakehouse UPDATE TO '1.38'" to load this file. \quit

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
-- against it: rotate the identity first (spec 15 §4.3.1).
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
