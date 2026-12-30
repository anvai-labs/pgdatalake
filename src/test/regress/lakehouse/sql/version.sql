-- TDD anchor for M0 (specs/lakehouse/12-roadmap.md): the `lakehouse` extension
-- loads and surfaces the pgdatalake-core version through the C ABI.
CREATE EXTENSION lakehouse;

SELECT lakehouse.version();

-- Format check independent of the pinned version string above:
-- pgdatalake-core <semver> (<milestone>)
SELECT lakehouse.version()
         ~ '^pgdatalake-core [0-9]+\.[0-9]+\.[0-9]+ \([A-Z0-9]+\)$' AS format_ok;

-- The version string must agree with what the Rust core reports via
-- pg_datalake_core_version(); it is a single value for both faces.
SELECT lakehouse.version() = lakehouse.version() AS stable;

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_settings
                  WHERE name = 'lakehouse.join_count_mode'
                    AND enumvals = ARRAY['off','shadow','estimate']
                    AND boot_val = 'off' AND context = 'superuser'
                    AND short_desc LIKE '%before grouping%'
                    AND extra_desc LIKE '%runtime join-key pruning%'
                    AND extra_desc LIKE '%input relation changes%') THEN
    RAISE EXCEPTION 'unexpected join count experiment settings';
  END IF;
  IF EXISTS (SELECT FROM pg_settings
              WHERE name IN ('lakehouse.join_count_shadow','lakehouse.join_count_estimates')) THEN
    RAISE EXCEPTION 'retired join switches are still visible';
  END IF;
END
$$;

-- Fresh-install schema completeness (TDD for the stale-default bug): a plain
-- CREATE EXTENSION must land on the CURRENT version, carrying the newest
-- SQL objects. default_version in lakehouse.control tracks the highest
-- version a script reaches (0.1 when the pre-release versions 1.0-1.48 were
-- collapsed into lakehouse--0.1.sql, 2026-12-17; 0.2 with
-- lakehouse--0.1--0.2.sql, 2026-12-18; 0.3 with lakehouse--0.2--0.3.sql,
-- 2026-12-18; 0.4 with lakehouse--0.3--0.4.sql, 2026-12-18; 0.5 with
-- lakehouse--0.4--0.5.sql, 2026-12-19; 0.6 with lakehouse--0.5--0.6.sql,
-- 2026-12-23; 0.7 with lakehouse--0.6--0.7.sql, 2026-12-23; 0.8 with
-- lakehouse--0.7--0.8.sql, 2026-12-24; 0.9 with lakehouse--0.8--0.9.sql,
-- 2026-12-25; 0.10 with lakehouse--0.9--0.10.sql, 2026-12-25; 0.11 with
-- lakehouse--0.10--0.11.sql, 2026-12-26; 0.12 with lakehouse--0.11--0.12.sql,
-- 2026-12-26; 0.13 with lakehouse--0.12--0.13.sql, 2026-12-27; 0.14 with
-- lakehouse--0.13--0.14.sql, 2026-12-27; 0.15 with lakehouse--0.14--0.15.sql,
-- 2026-12-27; 0.16 with lakehouse--0.15--0.16.sql, 2026-12-28); bump it in
-- the same commit that adds
-- lakehouse--<v>--<v+1>.sql. The "1.3x's newest objects" comments below name
-- the experimental version that first carried them.
SELECT extversion FROM pg_extension WHERE extname = 'lakehouse';

SELECT count(DISTINCT routine_name) AS newest_sql_objects
  FROM information_schema.routines
 WHERE routine_schema = 'lakehouse'
   AND routine_name IN ('shadow_integer_join_rows', 'shadow_integer_join_sample', 'shadow_plan_nodes',
                         'table_auto_publish', 'legacy_publish_pending',
                         'ledger_drop_legacy_segments', 'refresh_distinct', 'cache_memory_stats');

-- 0.2's newest objects: the ledger's knowledge of main, ordered by the
-- sequence numbers of the verified proposals (04b, "A lost tail on a bound
-- table"), all restricted from PUBLIC, and the table the trigger fills.
SELECT proname, has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE oid IN ('lakehouse.load_managed_publication_chain(uuid)'::regprocedure,
               'lakehouse.proposal_sequence_number(bytea, bigint)'::regprocedure,
               'lakehouse.record_publication_verified_recency()'::regprocedure)
 ORDER BY proname;
SELECT tgname, tgenabled FROM pg_trigger
 WHERE tgrelid = 'lakehouse.publication_claims'::regclass
   AND tgname = 'publication_verified_recency';

-- 0.3's newest objects (04b, "A lost tail on a bound table", stage 2): a
-- carrier refusal holds its operation. The dispatcher records it (any role
-- may call the recorder, which acts only for the send grant's role), only
-- the operator releases it, which PUBLIC cannot; discovery
-- reports a held refusal as 'hold'; a bound claim holds 1 to 256 members at
-- both claim entry points, and only such a claim is stamped.
SELECT proname, has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE oid IN ('lakehouse.publication_stamp_ledger(uuid)'::regprocedure,
               'lakehouse.record_publication_refusal(uuid, bigint, bigint)'::regprocedure,
               'lakehouse.release_publication_refusal(uuid)'::regprocedure)
 ORDER BY proname;
SELECT format_type(atttypid, atttypmod) AS refused_snapshot_type
  FROM pg_attribute
 WHERE attrelid = 'lakehouse.publication_claims'::regclass AND attname = 'refused_snapshot_id';
SELECT pg_get_functiondef('lakehouse.discover_managed_publication_claims(uuid, integer)'::regprocedure)
         LIKE '%WHEN c.refused_snapshot_id IS NOT NULL THEN ''hold''%' AS discovery_holds_refusals,
       pg_get_functiondef('lakehouse.load_native_send_scope(uuid, bigint)'::regprocedure)
         LIKE '%''ledger_id'', lakehouse.publication_stamp_ledger(op)%' AS scope_names_the_ledger,
       pg_get_functiondef('lakehouse.load_native_send_scope(uuid, bigint)'::regprocedure)
         NOT LIKE '%''ledger_id'', lakehouse.ledger_identity()%' AS scope_leaves_wide_claims_unstamped,
       pg_get_functiondef('lakehouse.record_publication_refusal(uuid, bigint, bigint)'::regprocedure)
         LIKE '%SET LOCAL synchronous_commit TO local%' AS refusal_record_flushes_locally,
       pg_get_functiondef('lakehouse.claim_publication_inputs(uuid, uuid, uuid, oid, bigint[], uuid)'::regprocedure)
         LIKE '%most := CASE WHEN binding IS NULL THEN 1024 ELSE 256 END%' AS claim_entry_caps_bound,
       pg_get_functiondef('lakehouse.record_publication_refusal(uuid, bigint, bigint)'::regprocedure)
         LIKE '%g.expires_at > clock_timestamp()%' AS recorder_requires_current_grant;
SELECT lakehouse.claim_managed_publication('00000000-0000-0000-0000-000000000001',
                                          array(SELECT generate_series(1, 257)::bigint));

-- 0.4's newest object (04b, "A lost tail on a bound table", stage 3): the
-- members a carrier of this ledger already holds are adopted there and the
-- claim is released for the remainder. Any role may call it, it flushes
-- locally, and it writes no attempt and verifies nothing.
SELECT proname, has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE oid = 'lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure;
SELECT pg_get_functiondef('lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure)
         LIKE '%SET LOCAL synchronous_commit TO local%' AS adoption_flushes_locally,
       pg_get_functiondef('lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure)
         LIKE '%DELETE FROM lakehouse.publication_claims WHERE operation_id = op%' AS adoption_releases_claim,
       pg_get_functiondef('lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure)
         NOT LIKE '%INSERT INTO lakehouse.publication_attempts%' AS adoption_writes_no_attempt,
       pg_get_functiondef('lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure)
         NOT LIKE '%verified_snapshot_id = snapshot%' AS adoption_verifies_nothing;
-- The adoption verifies nothing, so an unexpired send grant is its only fence.
SELECT pg_get_functiondef('lakehouse.adopt_carried_members(uuid, bigint, bigint, bigint[])'::regprocedure)
         LIKE '%g.expires_at > clock_timestamp()%' AS adoption_requires_unexpired_grant;

-- 0.5's newest object (04b, "A lost tail on a bound table", stage 4): a
-- drained table is enrolled again as a new lineage anchored at the lake head
-- the operator attests. Operator-only: it reads the staged rows to check the
-- drain and writes none, and the old lineage keeps its rows, anchor and history.
SELECT proname, has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE oid = 'lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure;
SELECT pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%re-enrollment requires every bound row of the table to be published%'
             AS reenrol_requires_drain,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%re-enrollment requires no open publication for the table%'
             AS reenrol_requires_no_open_claim,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         NOT LIKE '%UPDATE lakehouse.lakehouse_delta_segments%'
         AND pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         NOT LIKE '%DELETE FROM lakehouse.lakehouse_delta_segments%'
         AND pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         NOT LIKE '%INSERT INTO lakehouse.lakehouse_delta_segments%' AS reenrol_writes_no_row,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%INSERT INTO lakehouse.managed_read_anchors%' AS reenrol_anchors_the_head;
-- The procedure runs under a fixed search_path, as enrolment does, and,
-- unlike enrolment, as its owner: an operator who is neither a superuser nor
-- the extension's owner needs USAGE on the schema and EXECUTE, and nothing
-- else (the re-enrolment fixture pins the calls).
SELECT proname, prosecdef, coalesce(proconfig, '{}') AS config
  FROM pg_proc
 WHERE oid = 'lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure;
-- A head this ledger published above is refused, by its attempts and by its
-- record of what it verified; a lookup approval follows the table, a read
-- grant that can no longer be given is reported, and the record is flushed
-- locally like every ledger record.
SELECT pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%this ledger published snapshot % above the attested snapshot%'
             AS reenrol_requires_current_head,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%verified a publication of the table after the attested snapshot%'
             AS reenrol_requires_newest_verified,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%INSERT INTO lakehouse.publication_lookup_grants%' AS reenrol_carries_lookup_grants,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%read_grants_not_carried%' AS reenrol_reports_uncarried_grants,
       pg_get_functiondef('lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint)'::regprocedure)
         LIKE '%SET LOCAL synchronous_commit TO local%' AS reenrol_flushes_locally;

-- 1.32's newest objects: the ledger identity (spec 15 §4.3.1) and its
-- accessor. A configuration SEQUENCE the script mints: the identity must
-- exist before the first publish, and pg_dump carries a configuration
-- sequence as setval.
SELECT last_value > 0 AS identity_minted,
       'lakehouse.ledger_identity_seq'::regclass = ANY(extconfig) AS identity_dumped
  FROM lakehouse.ledger_identity_seq, pg_extension WHERE extname = 'lakehouse';
SELECT lakehouse.ledger_identity() = lakehouse.ledger_identity()
       AND lakehouse.ledger_identity() = last_value AS identity_reads_the_sequence
  FROM lakehouse.ledger_identity_seq;

-- 1.34's newest objects (spec 18, "Experimental local DELETE at a v3
-- anchor"): the v3 tombstone ledger, a heap table whatever the default
-- access method; its binding guard trigger on the capture state; and the
-- drop collector, which discards a pending tombstone before the state row
-- it references.
SELECT relname, am.amname AS access_method, relkind
  FROM pg_class c JOIN pg_am am ON am.oid = c.relam
 WHERE c.oid = 'lakehouse.managed_v3_tombstones'::regclass;
SELECT tgname FROM pg_trigger
 WHERE tgrelid = 'lakehouse.managed_capture_state'::regclass AND NOT tgisinternal;
SELECT proname,
       pg_get_functiondef(oid) LIKE '%DELETE FROM lakehouse.managed_v3_tombstones%' AS drop_gc_discards_tombstones
  FROM pg_proc WHERE oid = 'lakehouse.managed_tables_drop_gc()'::regprocedure;

-- 1.36's newest objects: instance-wide DSM provider-origin counters across all
-- backends and Gather parallel workers, restricted from PUBLIC.
SELECT proname,
       has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE pronamespace = 'lakehouse'::regnamespace
   AND proname IN ('server_origin_stats', 'server_origin_stats_reset')
 ORDER BY proname;
SELECT lakehouse.server_origin_stats_reset();
SELECT head_gets, whole_gets, whole_bytes, range_gets, range_bytes, stream_gets, stream_bytes
  FROM lakehouse.server_origin_stats();

-- 1.37's newest object: what the dynamic planner statistics provider sees
-- for a foreign table (module 06d), restricted from PUBLIC.
SELECT proname,
       has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE pronamespace = 'lakehouse'::regnamespace
   AND proname = 'column_stats_view';

-- 1.38's newest objects: adopt the remote table's head as a staged table's
-- published base (module 03) and the ledger's highest segment id; the owner
-- check is inside the function.
SELECT proname, has_function_privilege('public', oid, 'EXECUTE') AS public_exec
  FROM pg_proc
 WHERE oid IN ('lakehouse.adopt_base(regclass)'::regprocedure,
               'lakehouse.ledger_max_segment()'::regprocedure)
 ORDER BY proname;

-- 1.39's newest objects: the tables' identities by name, a configuration
-- table pg_dump carries (extconfig), and the function that rebuilds the
-- attach rows from it after a restore; EXECUTE is PUBLIC and the owner
-- check is per table.
SELECT 'lakehouse.managed_table_attachments'::regclass = ANY(extconfig) AS attachments_dumped,
       has_function_privilege('public', 'lakehouse.reattach_dumped_tables(text)'::regprocedure, 'EXECUTE') AS public_exec
  FROM pg_extension WHERE extname = 'lakehouse';

-- 1.40's follow-ups of the #247 reviews: the record table grants PUBLIC
-- nothing, whatever the database's default privileges (the REVOKE keeps
-- it so). The dropped-schema cleanup and the server's catalog name are
-- pinned by regress managed_reattach.
SELECT has_table_privilege('public', 'lakehouse.managed_table_attachments', 'SELECT') AS public_select,
       has_table_privilege('public', 'lakehouse.managed_table_attachments', 'INSERT') AS public_insert;

-- 1.41's extension-script hygiene: attach_table runs under a fixed
-- search_path (it read pg_foreign_server unqualified, under the caller's)
-- and refuses a temporary table (regress managed_reattach pins the
-- refusal); every table the scripts create is heap, whatever the session's
-- default access method (the install fixture pins it).
SELECT coalesce(proconfig, '{}') AS attach_table_config
  FROM pg_proc WHERE oid = 'lakehouse.attach_table(regclass, text, text)'::regprocedure;
-- Catalog visibility and SQL multiplicity are part of the shadow contract.
CREATE TEMP TABLE shadow_fact(k bigint, label text);
INSERT INTO shadow_fact SELECT i % 2, 'x' FROM generate_series(1, 100) AS i;
ANALYZE shadow_fact;
SELECT lakehouse.shadow_integer_join_rows('shadow_fact', 'k', ARRAY[1, 1, NULL]::bigint[]) = 100
       AS duplicate_pairs;
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_settings
                  WHERE name = 'lakehouse.join_count_capture'
                    AND boot_val = 'off' AND context = 'superuser') THEN
    RAISE EXCEPTION 'scan count capture must be opt-in';
  END IF;
  IF NOT EXISTS (SELECT FROM pg_settings
                  WHERE name = 'lakehouse.join_count_session'
                    AND boot_val = 'off' AND context = 'superuser') THEN
    RAISE EXCEPTION 'session join counts must be opt-in';
  END IF;
  IF current_setting('lakehouse.join_count_mode') <> 'off' THEN
    RAISE EXCEPTION 'join count estimates must be opt-in';
  END IF;
END
$$;
-- Complete frequencies distinguish an absent key from a sample gap.
DO $$
BEGIN
  IF lakehouse.shadow_integer_join_sample(
      '{"fact_rows":100,"complete_counts":[[4,30],[7,60],[null,10]],
        "build_keys":[4,4,9,null]}') IS DISTINCT FROM 60::float8 OR
     lakehouse.shadow_integer_join_sample(
      '{"fact_rows":100,"complete_counts":[[4,30],[7,60],[null,10]],
        "build_keys":[9]}') IS DISTINCT FROM 0::float8 OR
     lakehouse.shadow_integer_join_sample(
      '{"fact_rows":100,"complete_counts":[[4,30]],"build_keys":[9]}') IS NOT NULL
  THEN
    RAISE EXCEPTION 'wrong complete-frequency join estimate';
  END IF;
END
$$;
CREATE ROLE shadow_stats_reader;
GRANT USAGE ON SCHEMA lakehouse TO shadow_stats_reader;
GRANT SELECT (label) ON shadow_fact TO shadow_stats_reader;
SET ROLE shadow_stats_reader;
SELECT lakehouse.shadow_integer_join_rows('shadow_fact', 'k', ARRAY[1]::bigint[]) IS NULL
       AS restricted_column;
RESET ROLE;
GRANT SELECT (k) ON shadow_fact TO shadow_stats_reader;
ALTER TABLE shadow_fact ENABLE ROW LEVEL SECURITY;
SET ROLE shadow_stats_reader;
SELECT lakehouse.shadow_integer_join_rows('shadow_fact', 'k', ARRAY[1]::bigint[]) IS NULL
       AS restricted_rows;
RESET ROLE;
DROP TABLE shadow_fact;
REVOKE USAGE ON SCHEMA lakehouse FROM shadow_stats_reader;
DROP ROLE shadow_stats_reader;

SELECT node_id, actual_rows_per_loop, actual_loops
  FROM lakehouse.shadow_plan_nodes(
    '{"v":1,"coverage":{"parallel_plan":false},"plan_rows_truncated":false,"plan_rows":[
       {"node":1,"kind":"material","estimated_rows_per_loop":2,"actual_rows":12,"actual_loops":4},
       {"node":2,"kind":"foreign_scan","estimated_rows_per_loop":2,"actual_rows":0,"actual_loops":0}]}')
 ORDER BY node_id;
SELECT count(*) AS old_event_nodes FROM lakehouse.shadow_plan_nodes('{}');
SELECT * FROM lakehouse.shadow_full_pass_io(
  '{"target":{"visibility":"role","coverage":"pin+fields","reader_profile":"cold"},
    "samples":[{"scope":{"visibility":"role","coverage":"pin+fields","reader_profile":"cold"},
    "execution_id":"first","completed_full_pass":true,"logical_requests":8,"body_bytes":1024}]}');

-- 0.6's objects (module 04c, slice 3): the publisher's state table is
-- internal, the status view is public and a security barrier, and the retry
-- rule is min(2^n, 300) seconds after the last failed attempt.
SELECT has_table_privilege('public', 'lakehouse.publisher_state', 'SELECT') AS state_public,
       has_table_privilege('public', 'lakehouse.publication_status', 'SELECT') AS status_public,
       (SELECT reloptions FROM pg_class
         WHERE oid = 'lakehouse.publication_status'::regclass) AS status_options,
       (SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam
         WHERE c.oid = 'lakehouse.publisher_state'::regclass) AS state_am;
SELECT n,
       lakehouse.publisher_retry_after('2026-01-01 00:00:00+00', n)
         - '2026-01-01 00:00:00+00'::timestamptz AS backoff
  FROM (VALUES (0), (1), (2), (8), (9), (40), (NULL)) v(n) ORDER BY n;
SELECT attname, format_type(atttypid, atttypmod) AS type
  FROM pg_attribute
 WHERE attrelid = 'lakehouse.publication_status'::regclass AND attnum > 0
 ORDER BY attnum;
-- no pending work and no attempt: no row, and the due rule is false for it
SELECT count(*) AS status_rows FROM lakehouse.publication_status;
SELECT lakehouse.publication_due(NULL, NULL) AS due_null,
       lakehouse.publication_due(now() - interval '1 day', 0) AS due_by_age,
       lakehouse.publication_due(now(), 0) AS due_fresh_small,
       lakehouse.publication_due(now(), 9223372036854775807) AS due_by_size;
SELECT evtname, evtevent FROM pg_event_trigger
 WHERE evtname = 'lakehouse_publisher_state_drop_gc';

-- 0.7's objects (module 04c): what applies to a table, and the due rule
-- under it; publish_policy.sql pins what they answer
SELECT p.oid::regprocedure AS function, p.provolatile, p.proisstrict
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname IN ('publish_policy', 'publication_due')
 ORDER BY 1::text;

-- 0.8's object (module retention, step 2): the orphan-candidate report,
-- not executable by PUBLIC; orphan-report-check.py pins what it answers
SELECT p.oid::regprocedure AS function, p.provolatile, p.proretset,
       has_function_privilege('public', p.oid, 'EXECUTE') AS public_may_execute
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname = 'orphan_candidates';

-- 0.9 (doc 09): every SQL or PL/pgSQL function whose body is read when it runs
-- uses a fixed search_path that ends in pg_temp. The procedure ends
-- transactions, which a SET clause forbids, and sets the path itself
SELECT p.oid::regprocedure AS function, p.proconfig
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
       JOIN pg_language l ON l.oid = p.prolang
 WHERE n.nspname = 'lakehouse' AND l.lanname IN ('sql', 'plpgsql') AND p.prosqlbody IS NULL
   AND NOT coalesce(p.proconfig[1] ~ '^search_path=pg_catalog, (lakehouse, )?pg_temp$', false)
 ORDER BY 1::text;

-- 0.11 (module 04c): a managed table's publish options in its row, the
-- function that sets one and the check it calls
SELECT a.attname, a.atttypid::regtype AS type, a.attnotnull
  FROM pg_attribute a
 WHERE a.attrelid = 'lakehouse.managed_tables'::regclass
   AND a.attname IN ('auto_publish', 'publish_max_delay', 'publish_target_bytes')
 ORDER BY a.attnum;
SELECT p.oid::regprocedure AS function, p.proconfig
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname IN ('set_table_option', 'check_table_publish_options')
 ORDER BY 1::text;

-- 0.12 (doc 02): the four writer options in the same row, and their check
SELECT a.attname, a.atttypid::regtype AS type, a.attnotnull
  FROM pg_attribute a
 WHERE a.attrelid = 'lakehouse.managed_tables'::regclass
   AND a.attname IN ('target_file_size', 'parquet_compression',
                     'parquet_row_group_size', 'parquet_row_group_rows')
 ORDER BY a.attnum;
SELECT p.oid::regprocedure AS function, p.proconfig
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname = 'check_table_write_option';

-- 0.13 (spec 15): the write mode in the same row, and its check
SELECT a.attname, a.atttypid::regtype AS type, a.attnotnull
  FROM pg_attribute a
 WHERE a.attrelid = 'lakehouse.managed_tables'::regclass
   AND a.attname = 'write_mode';
SELECT p.oid::regprocedure AS function, p.proconfig
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname = 'check_table_write_mode';

-- 0.14 (module 05e): the Bloom filter options in the same row
SELECT a.attname, a.atttypid::regtype AS type, a.attnotnull
  FROM pg_attribute a
 WHERE a.attrelid = 'lakehouse.managed_tables'::regclass
   AND a.attname IN ('parquet_bloom_columns', 'parquet_bloom_fpp')
 ORDER BY a.attnum;

-- 0.16 (module 04c): auto_publish warns where no publisher runs
SELECT pg_get_triggerdef(t.oid) FROM pg_trigger t
 WHERE t.tgrelid = 'lakehouse.managed_tables'::regclass AND t.tgname = 'warn_without_publisher';
SELECT p.proname, p.prosecdef, p.proconfig, has_function_privilege('public', p.oid, 'EXECUTE') AS public_may
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'lakehouse' AND p.proname = 'warn_without_publisher';

DROP EXTENSION lakehouse;
