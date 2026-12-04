-- 1.30: publisher scope. The publisher background worker drains only the
-- tables that opted in with WITH (auto_publish = on); nothing is handed to the
-- worker by default. Manual lakehouse.publish_staged(relclass) and
-- lakehouse.publish_table(relclass) never consult the option.
--
-- Operator-visible form of the worker's discovery predicate (spec 15 §4.1):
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
