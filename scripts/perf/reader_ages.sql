-- Check the four reuse ages from one settings snapshot.
-- Run after loading lakehouse. Missing values remain NULL.
-- On an older build the catalog row previews the rounded upgrade value.
WITH settings AS MATERIALIZED (
    SELECT name, setting, unit, source, context
    FROM pg_catalog.pg_settings
    WHERE name IN ('lakehouse.data_validation_max_age',
                   'lakehouse.validation_max_age', 'lakehouse.table_max_age',
                   'lakehouse.catalog_config_max_age', 'lakehouse.catalog_config_ttl',
                   'lakehouse.cache_catalog_config')
), ages(name) AS (VALUES
    ('lakehouse.data_validation_max_age'),
    ('lakehouse.validation_max_age'),
    ('lakehouse.table_max_age'),
    ('lakehouse.catalog_config_max_age')
), requested AS (
    SELECT a.name, s.context, s.source, s.name AS source_name,
           CASE WHEN s.unit = 's' THEN s.setting::int
                WHEN s.unit = 'ms' THEN (s.setting::int + 500) / 1000
           END AS seconds
    FROM ages a
    LEFT JOIN LATERAL (
        SELECT * FROM settings
        WHERE name = a.name OR
              (a.name = 'lakehouse.catalog_config_max_age'
               AND name = 'lakehouse.catalog_config_ttl')
        ORDER BY name = a.name DESC LIMIT 1
    ) s ON true
)
SELECT name, seconds, context, source,
       CASE WHEN seconds IS NULL THEN 'unavailable'
            WHEN source_name = 'lakehouse.catalog_config_ttl'
            THEN 'upgrade preview from legacy milliseconds'
            ELSE 'current setting' END AS basis,
       CASE WHEN name = 'lakehouse.catalog_config_max_age'
            THEN (SELECT setting FROM settings WHERE name = 'lakehouse.cache_catalog_config')
            END AS compatibility_switch
FROM requested
ORDER BY name;
