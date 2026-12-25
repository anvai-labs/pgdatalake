-- A publish deletes the ledger rows that it published. A test that has to see
-- them, or to put them back, loads this file: lh_test.segments shows the
-- ledger with the deleted rows as they were (published, with their snapshot),
-- and an UPDATE or DELETE of it works on both. A row that an UPDATE makes
-- unpublished is in the ledger again, as after a restore of the database to a
-- point before the publish committed.
-- A second load changes nothing. DROP SCHEMA lh_test CASCADE removes it all.
SELECT to_regnamespace('lh_test') IS NULL AS lh_test_missing \gset
\if :lh_test_missing
BEGIN;
CREATE SCHEMA lh_test;
CREATE TABLE lh_test.published (LIKE lakehouse.lakehouse_delta_segments);
CREATE FUNCTION lh_test.keep() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO lh_test.published SELECT OLD.*;
    RETURN NULL;
END $$;
CREATE TRIGGER lh_test_keep AFTER DELETE ON lakehouse.lakehouse_delta_segments
    FOR EACH ROW WHEN (OLD.published) EXECUTE FUNCTION lh_test.keep();
CREATE VIEW lh_test.segments AS
    SELECT * FROM lakehouse.lakehouse_delta_segments
    UNION ALL
    SELECT * FROM lh_test.published;
CREATE FUNCTION lh_test.change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM lakehouse.lakehouse_delta_segments WHERE seg_id = OLD.seg_id;
    DELETE FROM lh_test.published WHERE seg_id = OLD.seg_id;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    ELSIF NEW.published THEN
        INSERT INTO lh_test.published SELECT NEW.*;
    ELSE
        INSERT INTO lakehouse.lakehouse_delta_segments OVERRIDING SYSTEM VALUE SELECT NEW.*;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER change INSTEAD OF UPDATE OR DELETE ON lh_test.segments
    FOR EACH ROW EXECUTE FUNCTION lh_test.change();
COMMIT;
\endif
