-- Opt in on a dedicated analytics connection after loading lakehouse.
-- Cached reads can outlive deletion or storage revocation by up to 600 s.
-- RESET lakehouse.data_validation_max_age restores the connection default.
DO $profile$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_settings
        WHERE name = 'lakehouse.data_validation_max_age' AND unit = 's'
    ) THEN
        RAISE EXCEPTION 'Load a lakehouse build that provides data_validation_max_age in seconds';
    END IF;
    SET lakehouse.data_validation_max_age = 600;
END
$profile$;
