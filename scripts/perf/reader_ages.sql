-- After loading the module, show current seconds or preview a legacy upgrade.
-- A missing registration is unknown. No legacy switch can override a new key.
WITH settings AS MATERIALIZED (
    SELECT name, setting, unit, source, context
    FROM pg_catalog.pg_settings WHERE name LIKE 'lakehouse.%'
), controls(name, prior) AS (VALUES
    ('lakehouse.parquet_validation_ttl_sec', 'lakehouse.data_validation_max_age'),
    ('lakehouse.metadata_validation_ttl_sec', 'lakehouse.validation_max_age'),
    ('lakehouse.catalog_table_ttl_sec', 'lakehouse.table_max_age'),
    ('lakehouse.catalog_config_ttl_sec', 'lakehouse.catalog_config_max_age')
)
SELECT c.name,
       CASE WHEN s.name = 'lakehouse.cache_catalog_config' THEN 0
            WHEN s.unit = 'ms' THEN (s.setting::int + 500) / 1000
            WHEN s.unit = 's' THEN least(s.setting::int, 600)
       END AS seconds,
       s.context, s.source, s.name AS source_name,
       CASE WHEN s.name IS NULL THEN 'unavailable'
            WHEN s.name = c.name THEN 'current setting'
            ELSE 'upgrade preview' END AS basis
FROM controls c
LEFT JOIN LATERAL (
    SELECT * FROM settings
    WHERE name IN (c.name, c.prior)
       OR (c.name = 'lakehouse.catalog_config_ttl_sec' AND
           (name = 'lakehouse.catalog_config_ttl'
            OR (name = 'lakehouse.cache_catalog_config' AND setting = 'off')))
    ORDER BY name = c.name DESC, name = 'lakehouse.cache_catalog_config' DESC,
             name = c.prior DESC LIMIT 1
) s ON true
ORDER BY c.name;
