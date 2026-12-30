-- another test may have created it; force a library load into THIS
-- backend either way: extension GUCs register per backend at load time
CREATE EXTENSION IF NOT EXISTS lakehouse;
SELECT lakehouse.version();

-- lakehouse GUC surface (spec 15 §7.2 P2): extension-defined via
-- DefineCustom*Variable in _PG_init — NO core edit (RULES §3 note).
-- Security posture: filesystem-path knobs are SUSET (RULES §6: cache/
-- delta dirs carry table data); tuning knobs are USERSET.

-- defaults
SHOW lakehouse.write_mode;
SHOW lakehouse.target_file_size;
SHOW lakehouse.publish_max_lag;
SHOW lakehouse.cache_max_bytes_kb;
-- The files after which a batch of a publish ends: only a superuser's tests lower it.
SHOW lakehouse.debug_publish_batch_files;
SET lakehouse.debug_publish_batch_files = 257;
CREATE ROLE regress_gucs_reader;
SET ROLE regress_gucs_reader;
SET lakehouse.debug_publish_batch_files = 1;
RESET ROLE;
DROP ROLE regress_gucs_reader;
-- Scan helper requests default off. Only preload can set the host limit.
DO $$ BEGIN
    IF current_setting('lakehouse.scan_helpers') <> '0'
        OR current_setting('lakehouse.scan_helper_server_limit')::int < 2
        OR (SELECT context FROM pg_settings WHERE name = 'lakehouse.scan_helper_server_limit') <> 'internal' THEN
        RAISE EXCEPTION 'unexpected scan helper defaults';
    END IF;
END $$;
SET lakehouse.scan_helpers = 3;
SHOW lakehouse.scan_helpers;
RESET lakehouse.scan_helpers;
SHOW lakehouse.scan_helpers;
-- a backend's memory of each catalog's configuration (spec 23 §4)
DO $$
BEGIN
    IF current_setting('lakehouse.catalog_config_ttl_sec') <> '10min'
       OR current_setting('lakehouse.metadata_validation_ttl_sec') <> '5min'
       OR EXISTS (SELECT FROM pg_settings WHERE name IN
           ('lakehouse.cache_catalog_config', 'lakehouse.validation_max_age')) THEN
        RAISE EXCEPTION 'unexpected reader age settings';
    END IF;
    SET LOCAL lakehouse.catalog_config_ttl_sec = 0;
    SET LOCAL lakehouse.metadata_validation_ttl_sec = 600;
    IF current_setting('lakehouse.catalog_config_ttl_sec') <> '0'
       OR current_setting('lakehouse.metadata_validation_ttl_sec') <> '10min' THEN
        RAISE EXCEPTION 'reader age override failed';
    END IF;
    RESET lakehouse.catalog_config_ttl_sec;
    IF current_setting('lakehouse.catalog_config_ttl_sec') <> '10min' THEN
        RAISE EXCEPTION 'catalog config TTL reset failed';
    END IF;
    BEGIN
        SET LOCAL lakehouse.metadata_validation_ttl_sec = 601;
        RAISE EXCEPTION 'accepted an invalid metadata age';
    EXCEPTION WHEN invalid_parameter_value THEN
        NULL;
    END;
END $$;
-- how long a backend uses a table's catalog answer (spec 23 §4); 0 asks on
-- every statement
DO $$
BEGIN
    IF current_setting('lakehouse.catalog_table_ttl_sec') <> '5min'
       OR current_setting('lakehouse.parquet_validation_ttl_sec') <> '0' THEN
        RAISE EXCEPTION 'unexpected table or data TTL';
    END IF;
    SET LOCAL lakehouse.catalog_table_ttl_sec = 0;
    SET LOCAL lakehouse.parquet_validation_ttl_sec = '5min';
    IF current_setting('lakehouse.catalog_table_ttl_sec') <> '0'
       OR current_setting('lakehouse.parquet_validation_ttl_sec') <> '5min' THEN
        RAISE EXCEPTION 'table or data TTL override failed';
    END IF;
END $$;
SET lakehouse.catalog_table_ttl_sec = '10min';
SET lakehouse.catalog_table_ttl_sec = '601s';
RESET lakehouse.catalog_table_ttl_sec;
SET lakehouse.parquet_validation_ttl_sec = '601s';
CREATE ROLE regress_gucs_reader;
SET ROLE regress_gucs_reader;
SET lakehouse.parquet_validation_ttl_sec = 1;
RESET ROLE;
DROP ROLE regress_gucs_reader;
-- table lookups one statement has in flight at once (spec 23 §4); 1 asks one
-- after another
SHOW lakehouse.catalog_concurrency;
SET lakehouse.catalog_concurrency = 1;
SHOW lakehouse.catalog_concurrency;
SET lakehouse.catalog_concurrency = 0;
SET lakehouse.catalog_concurrency = 33;
RESET lakehouse.catalog_concurrency;
SHOW lakehouse.catalog_concurrency;
-- the append commit's retry bound (module 05b §8): attempts after the first
SHOW lakehouse.commit_retries;
SET lakehouse.commit_retries = 0;
SHOW lakehouse.commit_retries;
SET lakehouse.commit_retries = -1;
SET lakehouse.commit_retries = 21;
RESET lakehouse.commit_retries;
SHOW lakehouse.commit_retries;
-- the memory a direct append stages before streaming rows into the writer
-- (module 05c); 0 streams from the first row
SHOW lakehouse.direct_stage_max_size;
SET lakehouse.direct_stage_max_size = '1MB';
SHOW lakehouse.direct_stage_max_size;
SET lakehouse.direct_stage_max_size = 0;
SHOW lakehouse.direct_stage_max_size;
SET lakehouse.direct_stage_max_size = -1;
SET lakehouse.direct_stage_max_size = '2GB';
RESET lakehouse.direct_stage_max_size;
SHOW lakehouse.direct_stage_max_size;

-- session set/reset round-trip
SET lakehouse.write_mode = 'staged';
SHOW lakehouse.write_mode;
RESET lakehouse.write_mode;
SHOW lakehouse.write_mode;

SET lakehouse.target_file_size = '256MB';
SHOW lakehouse.target_file_size;
RESET lakehouse.target_file_size;

SET lakehouse.publish_max_lag = 120;
SHOW lakehouse.publish_max_lag;
RESET lakehouse.publish_max_lag;
-- the worker waits the lag in milliseconds: the range keeps that in an int
SET lakehouse.publish_max_lag = 2147483;
SET lakehouse.publish_max_lag = 2147484;
RESET lakehouse.publish_max_lag;
-- the scheduler's two settings as module 04c states them
SELECT name, boot_val, min_val, max_val, unit, context FROM pg_settings
    WHERE name IN ('lakehouse.publish_max_delay', 'lakehouse.publish_target_bytes')
    ORDER BY name;
-- -1 is off; nothing lies between it and the minimum
ALTER SYSTEM SET lakehouse.publish_max_delay = 4;
ALTER SYSTEM SET lakehouse.publish_target_bytes = '1000kB';

SET lakehouse.cache_max_bytes_kb = '512MB';
SHOW lakehouse.cache_max_bytes_kb;
RESET lakehouse.cache_max_bytes_kb;

-- invalid enum value rejected loudly
SET lakehouse.write_mode = 'bogus';

-- invalid numeric rejected loudly (target file minimum 32MB, cache 0 to 4GB)
SET lakehouse.target_file_size = '0';
SET lakehouse.target_file_size = '31MB';
SET lakehouse.cache_max_bytes_kb = '5GB';
SET lakehouse.cache_max_bytes_kb = -1;
SET lakehouse.target_file_size = '4GB';
SHOW lakehouse.target_file_size;
RESET lakehouse.target_file_size;

-- One block budget in kB, including zero for bypass.
SELECT name, setting, unit, min_val, max_val, context FROM pg_settings
 WHERE name IN ('lakehouse.cache_enabled', 'lakehouse.cache_max_bytes', 'lakehouse.cache_max_bytes_kb');
SET lakehouse.cache_max_bytes_kb = 1;
SHOW lakehouse.cache_max_bytes_kb;
BEGIN;
SET LOCAL lakehouse.cache_max_bytes_kb = 0;
SHOW lakehouse.cache_max_bytes_kb;
ROLLBACK;
SHOW lakehouse.cache_max_bytes_kb;
SET lakehouse.cache_max_bytes_kb = '4GB';
SHOW lakehouse.cache_max_bytes_kb;
RESET lakehouse.cache_max_bytes_kb;
SHOW lakehouse.cache_max_bytes_kb;
SHOW lakehouse.rowgroup_pruning;
SET lakehouse.rowgroup_pruning = off;
SHOW lakehouse.rowgroup_pruning;
RESET lakehouse.rowgroup_pruning;
SHOW lakehouse.rowgroup_pruning;

-- reader request reuse (spec 23 §4): statement by default (2026-12-06,
-- spec 23 §9). A session that wants nothing shared sets the scope off;
-- RESET returns to the default.
SHOW lakehouse.reuse_scope;
SET lakehouse.reuse_scope = 'off';
SHOW lakehouse.reuse_scope;
SET lakehouse.reuse_scope = 'statement';
SHOW lakehouse.reuse_scope;
RESET lakehouse.reuse_scope;
SHOW lakehouse.reuse_scope;

SET lakehouse.reuse_scope = 'bogus';

-- manifest-length open (spec 23 §5): on by default (2026-12-06, spec 23 §9).
-- A session that wants the length probe back sets it off; RESET returns to
-- the default.
SHOW lakehouse.skip_file_head;
SET lakehouse.skip_file_head = off;
SHOW lakehouse.skip_file_head;
SET lakehouse.skip_file_head = on;
SHOW lakehouse.skip_file_head;
RESET lakehouse.skip_file_head;
SHOW lakehouse.skip_file_head;

-- validated cross-statement reuse of metadata (spec 23 §6): auto by default;
-- "root" is not offered, it would amend invariant I1
SHOW lakehouse.reuse_metadata;
SET lakehouse.reuse_metadata = 'validate';
SHOW lakehouse.reuse_metadata;
BEGIN;
SET LOCAL lakehouse.reuse_metadata = 'auto_prefix';
SET LOCAL lakehouse.manifest_validation_concurrency = 8;
DO $$ BEGIN
    IF current_setting('lakehouse.reuse_metadata') <> 'auto_prefix'
        OR current_setting('lakehouse.manifest_validation_concurrency') <> '8' THEN
        RAISE EXCEPTION 'metadata probe mode was not applied';
    END IF;
END $$;
ROLLBACK;
DO $$ BEGIN
    IF current_setting('lakehouse.manifest_validation_concurrency') <> '1' THEN
        RAISE EXCEPTION 'manifest window did not reset to serial';
    END IF;
END $$;
SET lakehouse.manifest_validation_concurrency = 0;
SET lakehouse.manifest_validation_concurrency = 9;
SET lakehouse.reuse_metadata = 'root';
RESET lakehouse.reuse_metadata;
SHOW lakehouse.reuse_metadata;

SELECT current_setting('lakehouse.join_key_pruning') = 'on'
   AND current_setting('lakehouse.rowgroup_pruning') = 'on'
   AND pg_size_bytes(current_setting('lakehouse.range_cache_memory_kb')) = 67108864
   AND pg_size_bytes(current_setting('lakehouse.range_cache_disk_kb')) = 4294967296
   AND (SELECT max_val::bigint FROM pg_settings WHERE name = 'lakehouse.range_cache_memory_kb') = 4194304
   AND (SELECT max_val::bigint FROM pg_settings WHERE name = 'lakehouse.range_cache_disk_kb') = 4194304 AS smart_defaults;
-- instance cache budgets (module 21a): 512 MiB resident by default, settable
-- up to 1 TiB; the private per-backend budgets above keep 64 MiB, 4 GiB and a
-- 4 GiB maximum because they multiply by the backend count. The cold tier's
-- directories (2026-12-15) replace the fixed disk budget: empty selects
-- $TMPDIR/lakehouse-cache under the automatic rule, and the cache worker
-- applies a change on reload. Without a preload the setting is fixed at
-- load, like the other instance budgets.
SELECT pg_size_bytes(current_setting('lakehouse.instance_cache_memory_kb')) = 536870912
   AND (SELECT max_val::bigint FROM pg_settings WHERE name = 'lakehouse.instance_cache_memory_kb') = 1073741824
   AND current_setting('lakehouse.instance_cache_dirs') = ''
   AND NOT EXISTS (SELECT 1 FROM pg_settings WHERE name = 'lakehouse.instance_cache_disk') AS instance_cache_defaults;
SHOW lakehouse.instance_cache_dirs;
SELECT boot_val, reset_val, source FROM pg_settings WHERE name = 'lakehouse.instance_cache_dirs';
SET lakehouse.instance_cache_dirs = 'none';
-- the tracked memory budget (module 21a, memory plan M1): opt-in and off
-- by default, and one cluster configuration authority, so never a session
-- setting. Preloaded, enabling it is a restart and a positive cap and its
-- reserve are reload targets (the preloaded fixture pins that); without a
-- preload the three are fixed at load, like the budgets above.
SELECT current_setting('lakehouse.memory_budget') = 'off'
   AND (SELECT context FROM pg_settings WHERE name = 'lakehouse.memory_budget') = 'internal'
   AND pg_size_bytes(current_setting('lakehouse.memory_total_kb')) = 0
   AND current_setting('lakehouse.memory_execution_reserve') = '0.25'
   AND (SELECT context FROM pg_settings WHERE name = 'lakehouse.memory_total_kb') = 'internal'
   AND (SELECT context FROM pg_settings WHERE name = 'lakehouse.memory_execution_reserve') = 'internal'
   AND (SELECT unit FROM pg_settings WHERE name = 'lakehouse.memory_total_kb') = 'kB'
   AND (SELECT source FROM pg_settings WHERE name = 'lakehouse.memory_total_kb') = 'default'
   AND (SELECT min_val::bigint FROM pg_settings WHERE name = 'lakehouse.memory_total_kb') = 0
   AND (SELECT max_val::bigint FROM pg_settings WHERE name = 'lakehouse.memory_total_kb') = 2147483647
   AND (SELECT max_val FROM pg_settings WHERE name = 'lakehouse.memory_execution_reserve') = '0.9' AS budget_defaults;
SHOW lakehouse.memory_budget;
SHOW lakehouse.memory_total_kb;
SHOW lakehouse.memory_execution_reserve;
SET lakehouse.memory_budget = on;
SET lakehouse.memory_total_kb = '1GB';
SET lakehouse.memory_execution_reserve = 0.5;
-- tracked memory of this backend's caches (memory plan M0): one jsonb
-- document naming every component; the owner reports from its own process
SELECT array_agg(k ORDER BY k) FROM (SELECT jsonb_object_keys(lakehouse.cache_memory_stats()) k) s;
-- A new backend has neither an opt-in mode nor any retained or pinned descriptors.
SELECT current_setting('lakehouse.parquet_metadata_cache') AS mode,
       stats->'parquet_metadata'->>'opens' AS opens,
       stats->'parquet_retention' AS retention
FROM lakehouse.cache_memory_stats() AS stats;
-- the counters belong to the backend that answers: this session has not
-- scanned, so every cache reads zero; the private spool's budget is its
-- setting (range_cache_disk_kb), read live, and is a budget, not a use
SELECT lakehouse.cache_memory_stats()->'block_cache'->>'charged' AS block,
       lakehouse.cache_memory_stats()->'metadata_store'->>'charged' AS store,
       lakehouse.cache_memory_stats()->'private_ranges'->>'charged' AS ranges,
       lakehouse.cache_memory_stats()->'private_spool' AS spool;
SET lakehouse.range_cache_disk_kb = '16MB';
SELECT lakehouse.cache_memory_stats()->'private_spool' AS spool;
RESET lakehouse.range_cache_disk_kb;
-- the owner's figures are shared: schema USAGE alone does not reach the
-- document, an explicit EXECUTE grant does (as for cache_delivery_stats(true))
CREATE ROLE memory_reader NOLOGIN;
GRANT USAGE ON SCHEMA lakehouse TO memory_reader;
SET ROLE memory_reader;
DO $$
BEGIN
    BEGIN
        PERFORM lakehouse.cache_memory_stats();
        RAISE EXCEPTION 'schema usage alone reached the owner document';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;
RESET ROLE;
GRANT EXECUTE ON FUNCTION lakehouse.cache_memory_stats() TO memory_reader;
SET ROLE memory_reader;
SELECT lakehouse.cache_memory_stats() IS NOT NULL AS reader;
RESET ROLE;
REVOKE ALL ON FUNCTION lakehouse.cache_memory_stats() FROM memory_reader;
REVOKE USAGE ON SCHEMA lakehouse FROM memory_reader;
DROP ROLE memory_reader;
SELECT jsonb_typeof(lakehouse.cache_memory_stats()->'owner') AS owner,
       jsonb_typeof(lakehouse.cache_memory_stats()->'block_cache'->'charged') AS charged,
       jsonb_typeof(lakehouse.cache_memory_stats()->'block_cache'->'entries') AS entries;

-- planner statistics source (module 06d): dynamic by default; the two
-- sources are the only spellings
SHOW lakehouse.stats_source;
SET lakehouse.stats_source = 'recorded';
SHOW lakehouse.stats_source;
SET lakehouse.stats_source = 'dynamic';
SHOW lakehouse.stats_source;
SET lakehouse.stats_source = 'local';
RESET lakehouse.stats_source;
SHOW lakehouse.stats_source;

-- the store's byte cap: bytes, shown in the largest unit that divides it
SHOW lakehouse.reuse_max_bytes;
SET lakehouse.reuse_max_bytes = '32MB';
SHOW lakehouse.reuse_max_bytes;
SET lakehouse.reuse_max_bytes = 1048576;
SHOW lakehouse.reuse_max_bytes;
SET lakehouse.reuse_max_bytes = 0;
SHOW lakehouse.reuse_max_bytes;
SET lakehouse.reuse_max_bytes = -1;
RESET lakehouse.reuse_max_bytes;
SHOW lakehouse.reuse_max_bytes;

-- Pin the PostgreSQL default selected in #169. See module 02e for
-- the digest-matched flag matrix and the signed SF1/SF10 controls.
SHOW lakehouse.read_window_growth;

-- Within-scan bounded range-window prefetch concurrency (default = 4,
-- PGC_USERSET, bounded to 1..=16).
SHOW lakehouse.range_prefetch_concurrency;
BEGIN;
SET LOCAL lakehouse.range_prefetch_concurrency = 1;
SHOW lakehouse.range_prefetch_concurrency;
ROLLBACK;
SHOW lakehouse.range_prefetch_concurrency;
SET lakehouse.range_prefetch_concurrency = 0;
SET lakehouse.range_prefetch_concurrency = 17;
RESET lakehouse.range_prefetch_concurrency;
SHOW lakehouse.range_prefetch_concurrency;

-- Guard against unmaterialized Nested Loop rescans over remote lakehouse inner inputs (B6).
SHOW lakehouse.nestloop_guard;
BEGIN;
SET LOCAL lakehouse.nestloop_guard = off;
SHOW lakehouse.nestloop_guard;
ROLLBACK;
SHOW lakehouse.nestloop_guard;
RESET lakehouse.nestloop_guard;
SHOW lakehouse.nestloop_guard;
-- Writer layout belongs to the table, independent of its write authority.
DO $$
BEGIN
    IF current_setting('lakehouse.target_file_size') <> '128MB'
       OR current_setting('lakehouse.parquet_row_group_size') <> '32MB'
       OR current_setting('lakehouse.parquet_row_group_rows') <> '262144'
       OR current_setting('lakehouse.parquet_compression') <> 'zstd' THEN
        RAISE EXCEPTION 'unexpected writer defaults';
    END IF;
END $$;
SET lakehouse.parquet_compression = 'snappy';
SET lakehouse.parquet_row_group_size = '128MB';
SET lakehouse.parquet_row_group_rows = 1048576;
RESET lakehouse.parquet_compression;
RESET lakehouse.parquet_row_group_size;
RESET lakehouse.parquet_row_group_rows;
CREATE SERVER writer_srv FOREIGN DATA WRAPPER lakehouse_fdw;
CREATE FOREIGN TABLE writer_ft (n bigint) SERVER writer_srv
    OPTIONS (table 'ns.ft', target_file_size '4GB', parquet_row_group_size '1kB',
             parquet_row_group_rows '1', parquet_compression 'uncompressed');
ALTER FOREIGN TABLE writer_ft OPTIONS (SET parquet_compression 'snappy');
DO $$
BEGIN
    IF NOT (SELECT ftoptions @> ARRAY['target_file_size=4GB', 'parquet_row_group_size=1kB',
                                      'parquet_row_group_rows=1', 'parquet_compression=snappy']
            FROM pg_foreign_table WHERE ftrelid = 'writer_ft'::regclass) THEN
        RAISE EXCEPTION 'foreign layout missing';
    END IF;
    BEGIN
        ALTER SERVER writer_srv OPTIONS (ADD target_file_size '128MB');
        RAISE EXCEPTION 'server supplied a table layout';
    EXCEPTION WHEN SQLSTATE 'HV00D' THEN NULL;
    END;
    BEGIN
        ALTER FOREIGN TABLE writer_ft OPTIONS (SET parquet_compression 'gzip');
        RAISE EXCEPTION 'invalid codec accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        ALTER FOREIGN TABLE writer_ft OPTIONS (SET target_file_size '4294967297');
        RAISE EXCEPTION 'overlarge target accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
END $$;
CREATE TABLE writer_mt (n bigint) USING lakehouse
    WITH (write_mode = staged, target_file_size = '32MB', parquet_row_group_size = '1024',
          parquet_row_group_rows = 1, parquet_compression = zstd);
ALTER TABLE writer_mt SET (target_file_size = '4294967296');
ALTER TABLE writer_mt RESET (parquet_compression);
DO $$
BEGIN
    IF NOT (SELECT reloptions @> ARRAY['target_file_size=4294967296', 'parquet_row_group_size=1024',
                                       'parquet_row_group_rows=1', 'write_mode=staged']
            AND NOT reloptions && ARRAY['parquet_compression=zstd']
            FROM pg_class WHERE oid = 'writer_mt'::regclass) THEN
        RAISE EXCEPTION 'managed layout missing';
    END IF;
    BEGIN
        ALTER TABLE writer_mt SET (target_file_size = '32MB', target_file_size = '64MB');
        RAISE EXCEPTION 'duplicate target accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        ALTER TABLE writer_mt SET (target_file_size = '-32MB');
        RAISE EXCEPTION 'negative target accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        ALTER TABLE writer_mt SET (parquet_row_group_size = '1023');
        RAISE EXCEPTION 'undersized group accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
    BEGIN
        ALTER TABLE writer_mt SET (parquet_row_group_rows = 1048577);
        RAISE EXCEPTION 'excess row limit accepted';
    EXCEPTION WHEN invalid_parameter_value THEN NULL;
    END;
END $$;
DROP TABLE writer_mt;
DROP FOREIGN TABLE writer_ft;
DROP SERVER writer_srv;
