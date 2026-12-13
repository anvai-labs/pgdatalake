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
