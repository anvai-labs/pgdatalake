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
