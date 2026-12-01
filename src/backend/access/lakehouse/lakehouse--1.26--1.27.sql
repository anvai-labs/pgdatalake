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
