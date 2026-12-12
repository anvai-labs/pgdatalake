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
SHOW lakehouse.cache_max_bytes;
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

SET lakehouse.cache_max_bytes = '512MB';
SHOW lakehouse.cache_max_bytes;
RESET lakehouse.cache_max_bytes;

-- invalid enum value rejected loudly
SET lakehouse.write_mode = 'bogus';

-- invalid numeric rejected loudly (min 32MB, max 4GB — kB bounds)
SET lakehouse.target_file_size = '0';
SET lakehouse.target_file_size = '31MB';
SET lakehouse.cache_max_bytes = '5GB';
SET lakehouse.target_file_size = '4GB';
SHOW lakehouse.target_file_size;
RESET lakehouse.target_file_size;

-- measurement gates (spec 15 §6.3a): server default on, session off/on
SHOW lakehouse.cache_enabled;
SET lakehouse.cache_enabled = off;
SHOW lakehouse.cache_enabled;
RESET lakehouse.cache_enabled;
SHOW lakehouse.cache_enabled;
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

-- validated cross-statement reuse of metadata (spec 23 §6): off unless the
-- session opts in; "root" is not offered, it would amend invariant I1
SHOW lakehouse.reuse_metadata;
SET lakehouse.reuse_metadata = 'validate';
SHOW lakehouse.reuse_metadata;
SET lakehouse.reuse_metadata = 'root';
RESET lakehouse.reuse_metadata;
SHOW lakehouse.reuse_metadata;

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

-- Within-scan bounded range-window prefetch concurrency (default-off = 1,
-- PGC_USERSET, bounded to 1..=16).
SHOW lakehouse.range_prefetch_concurrency;
BEGIN;
SET LOCAL lakehouse.range_prefetch_concurrency = 4;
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
