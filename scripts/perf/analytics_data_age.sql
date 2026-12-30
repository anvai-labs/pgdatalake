-- Opt in on a dedicated analytics connection after loading lakehouse.
-- Cached reads can outlive deletion or storage revocation by up to 600 s.
-- RESET lakehouse.parquet_validation_ttl_sec restores the connection default.
DO $profile$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_settings
        WHERE name = 'lakehouse.parquet_validation_ttl_sec' AND unit = 's'
    ) THEN
        RAISE EXCEPTION 'Load a lakehouse build that provides parquet_validation_ttl_sec in seconds';
    END IF;
    SET lakehouse.parquet_validation_ttl_sec = 600;
END
$profile$;
