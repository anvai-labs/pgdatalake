-- 1.32: the ledger identity (spec 15 §4.3.1). A legacy publish's operation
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
    'the identity this database stamps on every legacy publish carrier (spec 15 §4.3.1): minted by the extension script, carried by pg_upgrade and dump/restore';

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
    'mints a new ledger identity for this database (spec 15 §4.3.1): for a FORK of a database that will publish to the same remote table as its source; open publishes must be drained first';
REVOKE ALL ON FUNCTION lakehouse.ledger_identity_rotate() FROM PUBLIC;
