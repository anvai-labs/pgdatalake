import hashlib
from pathlib import Path
import types
import unittest
from unittest import mock

from tpcds_sweep import (
    CATALOG_KEYS,
    SETTINGS,
    CSV_COLUMNS,
    TARIFF,
    TIMEOUT_SQLSTATE,
    Arm,
    analyze_facts,
    arm_defect,
    csv_row,
    explain_document,
    explain_plan_arm,
    failed,
    foreign_scan_relations,
    list_attempts,
    list_pass,
    measure,
    p50,
    plan_only,
    plan_shape,
    per_execution,
    request_cost_usd,
    run_pair_pass,
    sample_of,
    sample_plan,
    sweep_list_row,
    sweep_plan_row,
    sweep_rows,
)

EMPTY = {key: 0 for key in ("head_gets", "whole_gets", "whole_bytes", "range_gets",
                            "range_bytes", "stream_gets", "stream_bytes")}
NO_CATALOG = {"catalog_config_gets": 0, "catalog_load_table_gets": 0}


class RequestCostTests(unittest.TestCase):
    def test_prices_gets_and_heads_at_the_read_rate_and_lists_at_their_rate(self):
        self.assertEqual(TARIFF.get_head_usd_per_1000, 0.0004)
        self.assertEqual(TARIFF.list_usd_per_1000, 0.005)
        origin = dict(EMPTY, head_gets=1000, whole_gets=10, range_gets=990, stream_gets=2)
        # 2,002 GET+HEAD at $0.0004/1,000 = $0.0008008 ...
        self.assertAlmostEqual(request_cost_usd(origin), 0.0008008)
        # ... plus 200 LIST at $0.005/1,000 = $0.001 -> $0.0018008
        self.assertAlmostEqual(request_cost_usd(origin, list_attempts=200), 0.0018008)

    def test_an_empty_ledger_costs_nothing(self):
        self.assertEqual(request_cost_usd(dict(EMPTY)), 0.0)


class SamplePlanTests(unittest.TestCase):
    def test_a_short_first_execution_earns_a_warmup_and_samples_to_the_maximum(self):
        self.assertEqual(sample_plan(3.5, 120), (1, 2))
        self.assertEqual(sample_plan(3.5, 120, samples_max=5), (1, 4))

    def test_a_long_first_execution_keeps_its_single_sample(self):
        self.assertEqual(sample_plan(300.0, 120), (0, 0))

    def test_the_threshold_itself_counts_as_long(self):
        self.assertEqual(sample_plan(120.0, 120), (0, 0))

    def test_a_maximum_of_one_sample_never_adds_a_warmup(self):
        self.assertEqual(sample_plan(1.0, 120, samples_max=1), (0, 0))


class SampleRecordTests(unittest.TestCase):
    """A sample is recorded as a dict and summarized by name (a pair pass once
    crashed summarizing tuples by name)."""

    def test_a_timed_outcome_is_a_sample_and_a_failure_is_not(self):
        sample = sample_of((1.23456, 100, "ab" * 32, "cd" * 32))
        self.assertEqual(sample, {"wall_s": 1.235, "rows": 100, "digest": "ab" * 32,
                                  "sequence_digest": "cd" * 32})
        self.assertFalse(failed((1.0, 100, "ab" * 32)))
        self.assertTrue(failed(("timeout", "canceling statement due to statement timeout")))
        self.assertTrue(failed(("error", "relation does not exist")))

    def test_p50_is_the_median_of_recorded_samples(self):
        rec = {"samples": [{"wall_s": 1.0}, {"wall_s": 5.0}, {"wall_s": 2.0}]}
        self.assertEqual(p50(rec), 2.0)
        self.assertIsNone(p50({"samples": []}))


class ArmDefectTests(unittest.TestCase):
    relations = ["catalog_sales", "item", "date_dim"]

    def test_dynamic_requires_at_least_one_table_load(self):
        catalog = {"catalog_config_gets": 1, "catalog_load_table_gets": 3}
        self.assertIsNone(arm_defect("dynamic", catalog, self.relations))
        # unrestricted UNION ALL legs (e.g. TPC-DS q2, q58) do not trigger
        # get_relation_stats_hook: fewer loads than planned tables is valid as
        # long as at least one table was loaded
        self.assertIsNone(arm_defect("dynamic", {"catalog_config_gets": 1, "catalog_load_table_gets": 1},
                                     self.relations))
        # a backend that keeps the catalog's configuration asks for none (spec 23 §4)
        self.assertIsNone(arm_defect("dynamic", {"catalog_config_gets": 0, "catalog_load_table_gets": 3},
                                     self.relations))

    def test_dynamic_without_a_table_load_is_not_in_effect(self):
        catalog = {"catalog_config_gets": 1, "catalog_load_table_gets": 0}
        defect = arm_defect("dynamic", catalog, self.relations)
        self.assertIn("0 load-table requests and used 0 kept answers for 3 planned table(s)", defect)

    def test_a_kept_answer_proves_dynamic_planning(self):
        # from its second query on a backend may have every table's answer
        # (lakehouse.catalog_table_ttl_sec, spec 23 §4): no request, still dynamic
        kept = dict(NO_CATALOG, table_answers_used=2)
        self.assertIsNone(arm_defect("dynamic", kept, self.relations))
        self.assertIsNone(arm_defect("dynamic", kept, self.relations, scope_off=True))
        self.assertIn("used 2 kept answers", arm_defect("recorded", kept, self.relations))
        self.assertIn("table_answers_used", CATALOG_KEYS)

    def test_a_receipt_shows_whether_metadata_checks_were_skipped(self):
        self.assertIn("validations_skipped", CATALOG_KEYS)
        self.assertIn("lakehouse.metadata_validation_ttl_sec", SETTINGS)
        self.assertIn("lakehouse.validation_max_age", SETTINGS)

    def test_a_receipt_records_the_age_of_data_file_checks(self):
        self.assertIn("lakehouse.parquet_validation_ttl_sec", SETTINGS)

    def test_dynamic_with_a_second_configuration_request_is_not_in_effect(self):
        # a planning cycle shares one configuration response (spec 23 §4)
        defect = arm_defect("dynamic", {"catalog_config_gets": 2, "catalog_load_table_gets": 3},
                            self.relations)
        self.assertIn("2 configuration and 3 load-table requests and used 0 kept answers for 3 planned table(s)", defect)

    def test_dynamic_with_the_scope_off_asks_once_per_walk(self):
        # lakehouse.reuse_scope = off: a planning cycle shares nothing, so
        # every walk may ask for the configuration and loads its table
        self.assertIsNone(arm_defect("dynamic", {"catalog_config_gets": 2, "catalog_load_table_gets": 2},
                                     self.relations, scope_off=True))
        defect = arm_defect("dynamic", {"catalog_config_gets": 3, "catalog_load_table_gets": 2},
                            self.relations, scope_off=True)
        self.assertIn("3 configuration and 2 load-table requests", defect)

    def test_dynamic_with_the_scope_on_refuses_a_request_per_walk(self):
        # one configuration request per walk with the scope on is the
        # planning scope failing to share (spec 23 §4)
        defect = arm_defect("dynamic", {"catalog_config_gets": 3, "catalog_load_table_gets": 3},
                            self.relations)
        self.assertIn("3 configuration and 3 load-table requests", defect)

    def test_recorded_makes_no_catalog_request(self):
        self.assertIsNone(arm_defect("recorded", dict(NO_CATALOG), self.relations))
        defect = arm_defect("recorded", {"catalog_config_gets": 1, "catalog_load_table_gets": 3},
                            self.relations)
        self.assertIn("recorded", defect)
        defect_list = arm_defect("recorded", dict(NO_CATALOG, catalog_list_gets=1), self.relations)
        self.assertIn("recorded", defect_list)
        defect_val = arm_defect("recorded", dict(NO_CATALOG, validate_gets=1), self.relations)
        self.assertIn("recorded", defect_val)

    def test_nothing_to_check_without_a_source_or_a_foreign_table(self):
        self.assertIsNone(arm_defect(None, {"catalog_config_gets": 9}, self.relations))
        self.assertIsNone(arm_defect("recorded", {"catalog_config_gets": 9}, []))


class PlanParsingTests(unittest.TestCase):
    def test_foreign_scan_relations_are_distinct_and_parsed_from_every_node(self):
        plan = [" Gather  (cost=..)",
                "   ->  Foreign Scan on store_sales ss  (cost=..)",
                "         Parallel Aware: true",
                "   ->  Foreign Scan on item",
                "   ->  Hash",
                "         ->  Foreign Scan on store_sales ss2",
                "         ->  Seq Scan on dates d"]
        self.assertEqual(foreign_scan_relations(plan), ["item", "store_sales"])

    def test_analyze_facts_walks_the_plan_for_foreign_scans_and_times(self):
        document = [{"Planning Time": 1.25, "Execution Time": 420.0, "Plan": {
            "Node Type": "Gather", "Plans": [{
                "Node Type": "Foreign Scan", "Relation Name": "store_sales",
                "Plan Rows": 1000, "Actual Rows": 28800992, "Actual Loops": 1,
                "Actual Total Time": 400.0, "Parallel Aware": True}]}}]
        facts = analyze_facts(document)
        self.assertEqual(facts["planning_ms"], 1.25)
        self.assertEqual(facts["execution_ms"], 420.0)
        self.assertEqual(facts["foreign_scans"], [{
            "relation": "store_sales", "plan_rows": 1000, "actual_rows": 28800992,
            "actual_loops": 1, "actual_total_ms": 400.0, "parallel_aware": True}])

    def test_an_explain_document_arrives_parsed_or_as_text(self):
        document = [{"Plan": {"Node Type": "Foreign Scan"}}]
        self.assertEqual(explain_document(document), document)
        self.assertEqual(explain_document('[{"Plan": {"Node Type": "Foreign Scan"}}]'), document)

    def test_list_attempts_sum_the_list_outcomes_of_the_reader_event(self):
        event = {"storage": {"scoped_s3": {"operations": {
            "whole_get": {"http_2xx": 40}, "range_get": {"http_2xx": 900},
            "list": {"in_flight": 0, "http_2xx": 3, "http_4xx": 1}}}}}
        self.assertEqual(list_attempts(event), 4)

    def test_list_attempts_are_unknown_without_a_storage_event(self):
        self.assertIsNone(list_attempts({"origin": {}}))
        self.assertIsNone(list_attempts(None))


class PlanShapeTests(unittest.TestCase):
    def test_costs_rows_and_the_settings_block_are_stripped(self):
        plan = [" Gather  (cost=1000.00..2004.75 rows=2 width=8)",
                "   Workers Planned: 2",
                "   Workers Launched: 0",
                "   ->  Parallel Foreign Scan on events  (cost=0.00..4.00 rows=400 width=8)",
                " Settings: num_workers = 2",
                "   lakehouse.stats_source = 'recorded'"]
        self.assertEqual(plan_shape(plan),
                         " Gather\n   Workers Planned: 2\n   Workers Launched: 0\n"
                         "   ->  Parallel Foreign Scan on events")

    def test_plans_that_differ_only_in_estimates_share_a_shape(self):
        a = [" Nested Loop  (cost=1.00 rows=10 width=8)", "   ->  Foreign Scan on item  (cost=0.00 rows=1 width=4)"]
        b = [" Nested Loop  (cost=9.00 rows=1000 width=8)", "   ->  Foreign Scan on item  (cost=0.00 rows=102000 width=4)"]
        self.assertEqual(plan_shape(a), plan_shape(b))


class ArmSpecTests(unittest.TestCase):
    def test_capture_complete_reader_controls_once(self):
        self.assertEqual(len(SETTINGS), len(set(SETTINGS)))
        for key in ("memory_budget", "memory_total_kb", "memory_execution_reserve",
                    "range_cache_memory_kb", "range_cache_disk_kb", "instance_cache_memory_kb",
                    "cache_max_bytes_kb", "reuse_max_bytes", "scan_helpers", "scan_helper_server_limit",
                    "file_open_concurrency", "file_open_server_limit", "transport_pool",
                    "read_window_growth", "read_coalescing", "decode_batch_rows", "parallel_small_ranges",
                    "range_prefetch_concurrency", "parquet_range_gap_bytes", "parquet_whole_group_threshold_bps",
                    "validation_age_shadow", "catalog_config_ttl_sec", "catalog_config_ttl"):
            self.assertIn("lakehouse." + key, SETTINGS)
        for name in ("max_worker_processes", "min_parallel_table_scan_size", "parallel_leader_participation",
                     "shared_buffers", "temp_file_limit"):
            self.assertIn(name, SETTINGS)

    def test_inherited_values_must_match_before_use_and_after_reconnect(self):
        driver = mock.Mock()
        conn = driver.connect.return_value
        cur = conn.cursor.return_value
        cache = "lakehouse.instance_cache_memory_kb"
        workers = "max_worker_processes"
        gather = "max_parallel_workers_per_gather"
        spec = (f"cache|expect.{cache}=4194304|expect.{workers}=20"
                f"|expect.{gather}=2@default")
        arm = Arm(spec)
        self.assertEqual(arm.set_statements, [])
        defaults = {cache: ["4194304", "command line"], workers: ["20", "configuration file"],
                    gather: ["2", "default"]}
        cur.fetchone.side_effect = [(100,), (False,)]
        cur.fetchall.return_value = [(key, *v) for key, v in defaults.items()]
        with mock.patch.dict("sys.modules", psycopg2=driver):
            arm.open("fixture")
            old = arm.identity()
            self.assertEqual(old["expected_settings"][cache], "4194304")
            for k, v in ((cache, ["524288", "default"]), (workers, ["8", "default"]),
                         (gather, ["2", "session"]), (workers, None)):
                current = dict(defaults, **{k: v})
                cur.fetchall.return_value = [(key, *v) for key, v in current.items() if v]
                with self.subTest(k=k, v=v), self.assertRaisesRegex(ValueError, k):
                    arm.open("fixture")
                self.assertIsNone(arm.conn)
                self.assertEqual(arm.identity(), old)

    def test_rejects_placeholder_cache_controls_on_the_wrong_server(self):
        for name in ("lakehouse.cache_enabled", "lakehouse.cache_max_bytes", "lakehouse.cache_max_bytes_kb",
                     "lakehouse.range_cache_memory_kb", "lakehouse.range_cache_disk_kb",
                     "lakehouse.instance_cache_memory_kb", "lakehouse.memory_total_kb",
                     "lakehouse.cross_execution_cache", "lakehouse.disk_cache_max_bytes",
                     "lakehouse.instance_cache_memory", "lakehouse.memory_total"):
            driver = mock.Mock()
            cur = driver.connect.return_value.cursor.return_value
            cur.fetchall.return_value = []
            cur.fetchone.side_effect = [(100,), (False,)]
            with mock.patch.dict("sys.modules", psycopg2=driver), self.assertRaisesRegex(ValueError, name):
                Arm(f"cache|{name}=0").open("fixture")

    def test_reject_ambiguous_or_unrecorded_expectations(self):
        for spec in ("bad|expect.unknown=4", "bad|expect.work_mem=", "bad|expect.work_mem=4@",
                     "bad|expect.work_mem=4|expect.work_mem=8", "bad|expect.statement_timeout=10",
                     "bad|expect.lakehouse.instance_cache_dirs=/private/location"):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                Arm(spec)

    def test_open_records_inherited_manifest_policy_and_session_override(self):
        # Simulate pg_settings returning only the names the arm requested.
        policy = {"lakehouse.reuse_metadata": ["auto_prefix", "database"],
                  "lakehouse.manifest_validation_concurrency": ["4", "session"]}
        for name in ("cte_pivot", "cte_predicate_pushdown", "group_estimates", "agg_pullup",
                     "join_count_mode", "join_count_session", "join_count_capture",
                     "reader_shadow", "nestloop_guard"):
            policy["lakehouse." + name] = ["off", "default"]
        policy["lakehouse.plan_rows_mode"] = ["default", "default"]
        policy["lakehouse.plan_rows_scale"] = ["1.5", "session"]
        policy["lakehouse.plan_rows_max"] = ["10000", "database"]
        policy["lakehouse.grouped_membership"] = ["auto", "default"]
        policy["lakehouse.instance_cache_memory_kb"] = ["524288", "default"]
        policy["lakehouse.range_cache_disk_kb"] = ["4194304", "default"]
        policy["lakehouse.instance_cache_dirs"] = ["/private/dir:32GiB", "configuration file"]
        driver = mock.Mock()
        cur = driver.connect.return_value.cursor.return_value
        cur.fetchall.side_effect = lambda: [
            (key, *policy[key]) for key in cur.execute.call_args.args[1][0] if key in policy]
        cur.fetchone.side_effect = [(123,), (True,)]
        arm = Arm("solo|lakehouse.manifest_validation_concurrency=4")
        with mock.patch.dict("sys.modules", psycopg2=driver):
            arm.open("fixture")
        policy["lakehouse.instance_cache_dirs"][0] = "configured:32GiB"
        self.assertEqual(arm.settings, policy)
        self.assertIn("lakehouse.cte_stats_hook", SETTINGS)
        self.assertEqual(arm.identity()["unavailable_rewrites"], ["lakehouse.cte_stats_hook"])
        self.assertEqual(arm.identity()["settings"]["lakehouse.cte_pivot"], ["off", "default"])
        self.assertEqual(arm.identity()["before_planning"], "lakehouse.version()")

    def test_join_count_mode_is_distinct_from_an_unavailable_hook(self):
        name = "lakehouse.join_count_mode"
        driver = mock.Mock()
        cur = driver.connect.return_value.cursor.return_value
        cur.fetchone.side_effect = [(101,), (True,), (102,), (True,), (103,), (True,), (104,), (True,)]
        arm = Arm("probe")
        available = {}
        cur.fetchall.side_effect = lambda: [
            (key, *available[key]) for key in cur.execute.call_args.args[1][0] if key in available]
        for state in (["off", "default"], ["shadow", "session"], ["estimate", "configuration file"], None):
            with self.subTest(state=state), mock.patch.dict("sys.modules", psycopg2=driver):
                available.clear()
                if state:
                    available[name] = state
                else:
                    available["lakehouse.join_count_estimates"] = ["off", "default"]
                    available["lakehouse.join_count_shadow"] = ["on", "session"]
                arm.open("fixture")
                identity = arm.identity()
                self.assertEqual(identity["settings"], available)
                self.assertEqual(name in identity["unavailable_rewrites"], state is None)

    def test_reconnect_cannot_mix_partial_settings_with_previous_identity(self):
        driver = mock.Mock()
        cur = driver.connect.return_value.cursor.return_value
        cur.fetchall.side_effect = [[("lakehouse.cte_pivot", v, "default")] for v in ("off", "on", "on")]
        cur.fetchone.side_effect = [(100,), (False,), ConnectionError("pid"), (200,), ConnectionError("grant")]
        arm = Arm("stock")
        with mock.patch.dict("sys.modules", psycopg2=driver):
            arm.open("fixture")
            previous = arm.identity()
            for stage in ("pid", "grant"):
                with self.assertRaisesRegex(ConnectionError, stage):
                    arm.open("fixture")
                self.assertEqual(arm.identity(), previous)

    def test_the_source_and_the_session_settings_come_apart(self):
        arm = Arm("recorded|source=recorded|lakehouse.stats_source=recorded|work_mem=64MB")
        self.assertEqual(arm.name, "recorded")
        self.assertEqual(arm.source, "recorded")
        self.assertEqual(arm.set_statements,
                         ["SET lakehouse.stats_source = 'recorded'", "SET work_mem = '64MB'"])

    def test_an_arm_may_assert_nothing(self):
        self.assertIsNone(Arm("defaults").source)

    def test_an_unknown_source_is_refused(self):
        with self.assertRaises(ValueError):
            Arm("typo|source=static")


class SweepRowTests(unittest.TestCase):
    def test_unavailable_delivery_is_never_a_zero_hit_measurement(self):
        arm = Arm("test")
        arm.cur = mock.Mock()
        arm.has_delivery = False
        self.assertIsNone(arm.delivery())
        arm.cur.execute.assert_not_called()
        arm.has_delivery = True
        for value in (None, "null", "[]", '{"version":true}', '{"version":1.0}', '{"version":2}'):
            with self.subTest(value=value):
                arm.cur.fetchone.return_value = (value,)
                self.assertIsNone(arm.delivery())

    def test_delivery_uses_server_totals_and_never_bills_cache_hits(self):
        from tpcds_sweep import delivery_delta
        start = dict(handle_hits=1, handle_bytes=40, memory_hits=2, memory_bytes=100,
                     disk_hits=1, disk_bytes=80, validation_probes=1, validated_objects=1)
        end = dict(start, memory_hits=6, memory_bytes=180, disk_hits=3, disk_bytes=120,
                   validation_probes=3, validated_objects=3)
        origin = dict(EMPTY, range_gets=2, range_bytes=2)
        execution = {"origin": dict(EMPTY), "server_origin": origin,
                     "delivery_v1": delivery_delta(start, end)}
        rec = {"status": "ok", "samples": [], "executions": 2, "execution": execution,
               "cache_condition": "warm", "plan": {"server_origin": dict(EMPTY)}}
        row = sweep_rows("tiny", 1, "select 1", "a", rec)
        self.assertEqual(row["cache_condition"], "warm")
        self.assertEqual(row["cache_served_bytes"], 60)
        self.assertEqual(row["origin_bytes"], 1)
        self.assertEqual(row["memory_hits"], 2)
        self.assertEqual(row["disk_hits"], 1)
        self.assertEqual(row["validation_probes"], 1)
        self.assertAlmostEqual(row["server_request_usd"], 0.0000004, places=10)
        self.assertEqual(row["requests"], 0)
        self.assertIsNone(delivery_delta(end, start))
        self.assertIsNone(delivery_delta(None, end))
        self.assertIsNone(delivery_delta({}, {}))
        del execution["delivery_v1"]
        self.assertIsNone(sweep_rows("tiny", 1, "select 1", "a", rec)["cache_served_bytes"])

    def test_request_columns_are_per_execution_means_and_the_plan_is_its_own(self):
        execution = dict(EMPTY, head_gets=0, whole_gets=30, range_gets=9000, range_bytes=900_000_000,
                         whole_bytes=30_000)
        rec = {"status": "ok", "samples": [{"wall_s": 1.0}, {"wall_s": 1.2}, {"wall_s": 0.8}],
               "warmups": 1, "executions": 4, "digest": "d" * 64, "rows": 100, "p50": 1.0,
               "workers": [2], "relations": ["store_sales"],
               "plan": {"origin": dict(EMPTY, whole_gets=3, whole_bytes=9000),
                        "catalog": {"catalog_config_gets": 1, "catalog_load_table_gets": 1}},
               "execution": {"origin": execution, "server_origin": dict(execution),
                             "catalog": dict(NO_CATALOG, catalog_config_gets=8,
                                             catalog_load_table_gets=8),
                             "beyond_backend": dict(EMPTY)},
               "analyze": {"planning_ms": 2.0, "execution_ms": 990.0},
               "request_usd": {"plan": 0.0000012, "execution": 0.003612, "beyond_backend": 0.0}}
        row = sweep_rows("sf10-smoke10", 72, "SELECT 1", "dynamic", rec)
        self.assertEqual(tuple(row), CSV_COLUMNS)
        self.assertEqual(row["requests"], 2257.5)          # (30 + 9000) / 4 executions
        self.assertEqual(row["range_get"], 2250.0)
        self.assertEqual(row["exec_catalog_config_gets"], 2.0)
        self.assertEqual(row["plan_object_gets"], 3)      # the plan's own ledger, not divided
        self.assertEqual(row["plan_catalog_load_table_gets"], 1)
        self.assertEqual(row["seconds"], 1.0)
        self.assertEqual(row["samples"], 3)
        self.assertAlmostEqual(row["request_usd"], 0.0000012 + 0.003612 / 4)

    def test_a_timeout_keeps_the_requests_it_made_and_says_why(self):
        rec = {"status": "TIMEOUT: canceling statement due to statement timeout", "samples": [],
               "warmups": 0, "executions": 1, "workers": [], "relations": ["catalog_sales"],
               "plan": {"origin": dict(EMPTY), "catalog": dict(NO_CATALOG, catalog_config_gets=1,
                                                               catalog_load_table_gets=1)},
               "execution": {"origin": dict(EMPTY, range_gets=5000), "catalog": dict(NO_CATALOG)}}
        row = sweep_rows("c", 98, "SELECT 1", "recorded", rec)
        self.assertTrue(row["status"].startswith("TIMEOUT"))
        self.assertEqual(row["requests"], 5000.0)
        self.assertIsNone(row["seconds"])
        self.assertEqual(row["reason"], rec["status"])

    def test_per_execution_divides_and_rounds(self):
        self.assertEqual(per_execution(9, 4), 2.25)
        self.assertIsNone(per_execution(None, 1))


class PassRowTests(unittest.TestCase):
    def test_cold_warm_plan_cannot_ignore_a_second_configuration(self):
        opts = types.SimpleNamespace(arms=["default", "other|expect.work_mem=128"])
        with mock.patch.object(Arm, "open"), self.assertRaisesRegex(ValueError, "one arm"):
            plan_only("fixture", {}, opts, {})

    def test_plan_without_overrides_emits_both_priced_intervals_without_empty_set(self):
        settings = []
        opts = types.SimpleNamespace(arms=['default'], retry_cap=90, out=Path('.'))
        cost = mock.Mock()
        records = {}

        def opened(arm, dsn):
            settings.extend(arm.set_statements)
            arm.pid = 1 if arm.name == 'warm' else 2
            arm.settings = {'work_mem': ['4096', 'session']}

        with (mock.patch.object(Arm, 'open', opened),
              mock.patch('tpcds_sweep.explain_plan_arm', side_effect=lambda *_: {'status': 'ok', 'server_origin': EMPTY}),
              mock.patch('tpcds_sweep.write_line')):
            plan_only(None, {1: 'SELECT 1'}, opts, records, cost=cost)
        for arm, pid in [('cold', 2), ('warm', 1)]:
            self.assertEqual(records[1][arm]['connection']['pid'], pid)
            self.assertEqual(records[1][arm]['connection']['settings']['work_mem'][0], '4096')
        self.assertEqual(settings, [])
        self.assertEqual([call.args[2] for call in cost.record.call_args_list], ['cold', 'warm'])

    def test_list_diagnostics_opt_in_before_recording_settings(self):
        arm = Arm("diagnostic|source=dynamic")
        self.assertFalse(any("telemetry" in s for s in arm.set_statements))
        applied = []
        with mock.patch.object(arm, "open", lambda dsn: applied.extend(arm.set_statements)):
            list_pass([arm], None, {}, None, {})
        self.assertIn("SET lakehouse.telemetry = on", applied)
        self.assertIn("SET lakehouse.telemetry_storage_attempts = on", applied)

    def test_a_row_is_in_the_declared_column_order_and_refuses_unknown_columns(self):
        row = csv_row(q=7, arm="dynamic", list_gets=3)
        self.assertEqual(tuple(row), CSV_COLUMNS)
        self.assertEqual((row["q"], row["arm"], row["list_gets"], row["seconds"]), (7, "dynamic", 3, None))
        with self.assertRaises(KeyError):
            csv_row(secnods=1.0)

    def test_the_list_pass_row_says_unknown_when_the_query_did_not_finish(self):
        timed_out = sweep_list_row("c", 98, "SELECT 1", "dynamic",
                                   {"status": "TIMEOUT: ...", "list": None})
        self.assertEqual(timed_out["list_gets"], None)
        self.assertIn("unknown", timed_out["reason"])
        self.assertIn("TIMEOUT", timed_out["status"])
        done = sweep_list_row("c", 1, "SELECT 1", "dynamic", {"status": "ok", "list": 0})
        self.assertEqual((done["list_gets"], done["reason"], done["status"]), (0, "", "ok"))

    def test_the_plan_pass_row_reports_what_one_explain_cost(self):
        rec = {"catalog": {"catalog_config_gets": 1, "catalog_load_table_gets": 2},
               "origin": dict(EMPTY, whole_gets=5, range_gets=2), "request_usd": 2.8e-06,
               "arm_defect": None}
        row = sweep_plan_row("c", 3, "SELECT 1", "cold", rec)
        self.assertEqual((row["arm"], row["status"], row["plan_object_gets"],
                          row["plan_catalog_load_table_gets"], row["request_usd"]),
                         ("cold", "ok", 7, 2, 2.8e-06))
        self.assertIsNone(row["seconds"])
        invalid = sweep_plan_row("c", 3, "SELECT 1", "warm", dict(rec, arm_defect="dynamic: 0 loads"))
        self.assertEqual((invalid["status"], invalid["reason"]), ("INVALID", "dynamic: 0 loads"))
        failed = sweep_plan_row("c", 3, "SELECT 1", "cold", {"error": "boom"})
        self.assertEqual((failed["status"], failed["reason"]), ("INVALID", "boom"))


class _FakeTimeout(Exception):
    pgcode = TIMEOUT_SQLSTATE


class _FakeArm:
    """In-memory stand-in for Arm: records statements, timeouts, resets, and
    returns controlled plans, ledgers, and query rows."""

    def __init__(self, name, source, plan_catalog=None, plan_origin=None, rows=None,
                 timeout_first=False, fail_on_executions=None, reported_source=None,
                 raise_on_explain=None, log=None):
        self.name = name
        self.source = source
        self.reported_source = source if reported_source is None else reported_source
        self.plan_catalog = plan_catalog if plan_catalog is not None else (
            {"catalog_config_gets": 1, "catalog_load_table_gets": 1} if source == "dynamic" else {})
        self.plan_origin = plan_origin if plan_origin is not None else (
            {"whole_gets": 3} if source == "dynamic" else {})
        self.rows = [(1,)] if rows is None else rows
        self.timeout_first = timeout_first
        self.fail_on_executions = set(fail_on_executions or ())
        self.raise_on_explain = raise_on_explain
        self.log = log if log is not None else []
        self.timeouts = []
        self.query_executions = 0
        self.pid = 1
        self.pivot = "off"
        self._origin = dict(EMPTY)
        self._catalog = {k: 0 for k in CATALOG_KEYS}
        self._last = None
        self.cur = self

    def identity(self):
        return {"pid": self.pid, "settings": {"lakehouse.cte_pivot": [self.pivot, "default"]}}

    def open(self, dsn):
        self.pid += 1
        self.pivot = "on"

    def scope_off(self):
        return False

    def timeout(self, seconds):
        self.timeouts.append(seconds)

    def reset(self):
        self._origin = dict(EMPTY)
        self._catalog = {k: 0 for k in CATALOG_KEYS}

    def ledgers(self):
        return dict(self._origin), dict(self._origin), dict(self._catalog), None

    def loadavg(self):
        return "0.10"

    def execute(self, sql, params=None):
        if sql.startswith("EXPLAIN (COSTS ON"):
            self.log.append((self.name, "explain", sql))
            if self.raise_on_explain is not None:
                raise self.raise_on_explain
            for k, v in self.plan_origin.items():
                self._origin[k] += v
            for k, v in self.plan_catalog.items():
                self._catalog[k] += v
            self._last = [("Foreign Scan on store_sales  (cost=0.00..1.00 rows=10 width=4)",)]
            if "FORMAT JSON" in sql:
                scan = {"Node Type": "Foreign Scan", "Relation Name": "store_sales"}
                self._last = [([{"Plan": {"Node Type": "Gather", "Plans": [scan]}}],)]
        elif sql == "SELECT current_setting('lakehouse.stats_source')":
            self._last = [(self.reported_source,)]
        elif sql.startswith("EXPLAIN (ANALYZE"):
            self._origin["head_gets"] += 1
            self._last = [([{"Planning Time": 1.0, "Execution Time": 2.0,
                             "Plan": {"Node Type": "Foreign Scan", "Relation Name": "store_sales",
                                      "Plan Rows": 10, "Actual Rows": 10, "Actual Loops": 1,
                                      "Actual Total Time": 1.5, "Parallel Aware": False}}],)]
        else:
            self.log.append((self.name, "exec", sql))
            self.query_executions += 1
            self._origin["range_gets"] += 2
            if (self.timeout_first and self.query_executions == 1) or self.query_executions in self.fail_on_executions:
                raise _FakeTimeout("canceling statement due to statement timeout")
            self._last = list(self.rows)

    def fetchall(self):
        return self._last

    def fetchone(self):
        return self._last[0]


def _opts(**overrides):
    defaults = dict(cap=300, retry_cap=900, adaptive_under=120.0, samples_max=3)
    defaults.update(overrides)
    return types.SimpleNamespace(**defaults)


class MeasureAndPairTests(unittest.TestCase):
    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_reordered_rows_keep_bag_and_change_sequence_without_reexecution(self):
        rows = [(2,), (1,), (1,)]
        arms = [_FakeArm("a", "dynamic", rows=rows), _FakeArm("b", "dynamic", rows=rows[::-1])]
        a, b = [measure(arm, "SELECT 1", _opts(samples_max=1))["samples"][0] for arm in arms]
        self.assertEqual(a["digest"], b["digest"])
        self.assertEqual(a["sequence_digest"], hashlib.sha256(b"[2]\n[1]\n[1]\n").hexdigest())
        self.assertNotEqual(a["sequence_digest"], b["sequence_digest"])
        self.assertEqual([arm.query_executions for arm in arms], [1, 1])

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_execution_error_keeps_state_without_retry_or_partial_sample(self):
        arm = _FakeArm("a", "dynamic")
        execute = arm.execute

        class ReadError(Exception):
            pgcode = "58030"

        def fail_query(sql, params=None):
            if sql == "SELECT 1":
                raise ReadError("read failed")
            return execute(sql, params)

        arm.execute = fail_query
        record = measure(arm, "SELECT 1", _opts())
        self.assertEqual(record["samples"], [])
        self.assertEqual([(a["status"], a["sqlstate"]) for a in record["attempts"]],
                         [("error", "58030")])

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_post_retry_ledger_loss_and_reconnect_preserve_earlier_evidence(self):
        arm = _FakeArm("stock", "recorded", timeout_first=True)
        read = arm.ledgers
        calls = 0

        def lose_ledger():
            nonlocal calls
            calls += 1
            if calls == 3:
                raise ConnectionError("lost after retry")
            return read()

        arm.ledgers = lose_ledger
        records = {}
        result = run_pair_pass([arm], [(4, "SELECT 4"), (11, "SELECT 11")],
                               _opts(samples_max=1), records, dsn="fixture")
        self.assertEqual(result, ([], 0, 1))
        first, second = records[4]["stock"], records[11]["stock"]
        self.assertTrue(first["status"].startswith("DRIVER_ERROR"))
        self.assertEqual([a["status"] for a in first["attempts"]], ["timeout", "ok"])
        self.assertEqual(first["attempts"][0]["sqlstate"], "57014")
        self.assertEqual(len(first["samples"]), 1)
        self.assertTrue(first["missing_logical_phases"])
        self.assertIsNone(sweep_rows("c", 4, "SELECT 4", "stock", first)["seconds"])
        self.assertEqual(second["status"], "ok")
        self.assertEqual([r["connection"]["pid"] for r in (first, second)], [1, 2])
        self.assertEqual([r["connection"]["settings"]["lakehouse.cte_pivot"][0]
                          for r in (first, second)], ["off", "on"])

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_failed_reconnect_cannot_erase_the_completed_query(self):
        arm = _FakeArm("fdw", "recorded")
        plan = arm.ledgers()
        records = {}
        with mock.patch.object(arm, "ledgers", side_effect=[plan, ConnectionError("lost")]), \
                mock.patch.object(arm, "open", side_effect=ConnectionError("offline")):
            result = run_pair_pass([arm], [(4, "SELECT 4"), (11, "SELECT 11")],
                                   _opts(samples_max=1), records, dsn="fixture")
        self.assertEqual(result, ([], 0, 2))
        self.assertEqual(records[4]["fdw"]["attempts"][0]["status"], "ok")
        self.assertIsNone(records[11]["fdw"]["connection"])
        self.assertEqual(arm.query_executions, 1)

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_encoding_failure_records_fetch_and_keeps_driver_error(self):
        arm = _FakeArm("fdw", "recorded", rows=[(object(),)], timeout_first=True)
        records = {}
        result = run_pair_pass([arm], [(4, "SELECT 4")], _opts(samples_max=1), records)
        self.assertEqual(result, ([], 0, 1))
        rec = records[4]["fdw"]
        self.assertEqual([a["status"] for a in rec["attempts"]], ["timeout", "fingerprint_error"])
        self.assertEqual(rec["attempts"][1]["cap_s"], 900)
        self.assertGreaterEqual(rec["attempts"][1]["wall_s"], 0)
        self.assertEqual(rec["samples"], [])

    def test_both_runners_freeze_the_selected_source_before_the_first_arm(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from tpcds_sweep import query_texts
        with TemporaryDirectory() as directory:
            for q in (1, 2, 3):
                (Path(directory) / f"query{q}.sql").write_text(f"SELECT {q};\n")
            selected = query_texts(directory, only={1, 3}, skip={3})
            (Path(directory) / "query1.sql").write_text("SELECT 2;")
            self.assertEqual(selected, {1: "SELECT 1"})


    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_capture_preserves_full_separate_analysis_without_another_execution(self):
        for capture in (False, True):
            arm = _FakeArm("recorded", "recorded")
            with mock.patch.object(arm, "execute", wraps=arm.execute) as execute:
                rec = measure(arm, "SELECT 1", _opts(samples_max=1, capture_plan=capture))
            statements = [c.args[0] for c in execute.call_args_list if c.args[0].startswith("EXPLAIN (ANALYZE")]
            self.assertEqual(len(statements), 1)
            self.assertEqual(arm.query_executions, 1)
            self.assertEqual(rec["executions"], 1)
            self.assertEqual("VERBOSE" in statements[0], capture)
            self.assertEqual("SETTINGS" in statements[0], capture)
            self.assertEqual("document" in rec["analyze"], capture)
            if capture:
                self.assertEqual(rec["analyze"]["document"], arm.fetchone()[0])
            self.assertEqual(rec["sql_sha256"], hashlib.sha256(b"SELECT 1").hexdigest())

    def test_pair_csv_uses_measured_sql_even_if_source_changes(self):
        rec = {"status": "TIMEOUT", "samples": [], "sql_sha256": "original"}
        row = sweep_rows("tiny", 1, "changed", "dynamic", rec)
        self.assertEqual(row["sql_sha256"], "original")

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_measure_resets_before_explain_so_prior_requests_do_not_pollute_plan(self):
        arm = _FakeArm("recorded", "recorded")
        # Stale activity left in the ledgers from before measure() started.
        arm._origin["whole_gets"] = 77
        arm._catalog["catalog_config_gets"] = 5
        arm._catalog["catalog_load_table_gets"] = 5
        rec = measure(arm, "SELECT 1", _opts())
        self.assertEqual(rec["status"], "ok")
        self.assertEqual(rec["plan"]["origin"]["whole_gets"], 0)
        self.assertEqual(rec["plan"]["catalog"]["catalog_load_table_gets"], 0)

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_measure_rejects_an_arm_whose_plan_disproves_its_source(self):
        bad_dynamic = _FakeArm("dynamic", "dynamic", plan_catalog={})
        rec = measure(bad_dynamic, "SELECT 1", _opts())
        self.assertTrue(rec["status"].startswith("ARM_INVALID:"), rec["status"])
        self.assertEqual(bad_dynamic.query_executions, 0)

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_retried_query_keeps_its_single_sample_and_never_runs_more_under_retry_cap(self):
        arm = _FakeArm("recorded", "recorded", timeout_first=True)
        # Even when the paired arm decided (1, 2), a retried arm takes no extra samples.
        rec = measure(arm, "SELECT 1", _opts(cap=10, retry_cap=30), samples_for=(1, 2))
        self.assertEqual(rec["status"], "ok")
        self.assertEqual(rec["retried_at"], 30)
        self.assertEqual([(a["phase"], a["cap_s"], a["status"]) for a in rec["attempts"]],
                         [("sample", 10, "timeout"), ("retry", 30, "ok")])
        self.assertEqual(rec["attempts"][0]["sqlstate"], "57014")
        self.assertGreaterEqual(rec["attempts"][0]["wall_s"], 0)
        self.assertEqual(rec["attempts"][1]["wall_s"], rec["samples"][0]["wall_s"])
        self.assertEqual(len(rec["samples"]), 1)
        self.assertEqual(rec["warmups"], 0)
        self.assertEqual(arm.query_executions, 2)       # 1 timed-out + 1 retried, no further samples

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_cost_includes_timed_out_first_attempt_and_analysis(self):
        arm = _FakeArm('dynamic', 'dynamic', timeout_first=True)
        rec = measure(arm, 'SELECT 1', _opts(cap=1, retry_cap=2))
        self.assertEqual(rec['cost_origin']['range_gets'], 4)
        self.assertEqual(rec['cost_origin']['whole_gets'], 3)
        self.assertEqual(rec['cost_origin']['head_gets'], 1)
        self.assertEqual(rec['execution']['server_origin']['range_gets'], 2)

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_pair_pass_interleaves_arms_and_alternates_which_goes_first(self):
        log = []
        dyn = _FakeArm("dynamic", "dynamic", log=log)
        rec_arm = _FakeArm("recorded", "recorded", log=log)
        records = {}
        mismatches, invalid, driver_errors = run_pair_pass(
            [dyn, rec_arm], [(1, "SELECT 1"), (2, "SELECT 2"), (3, "SELECT 3")],
            _opts(samples_max=1), records)
        self.assertEqual((mismatches, invalid, driver_errors), ([], 0, 0))
        self.assertEqual([records[q]["first"] for q in (1, 2, 3)],
                         ["dynamic", "recorded", "dynamic"])
        explains = [(name, sql) for name, kind, sql in log if kind == "explain"]
        self.assertEqual(explains, [
            ("dynamic", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 1"),
            ("recorded", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 1"),
            ("recorded", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 2"),
            ("dynamic", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 2"),
            ("dynamic", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 3"),
            ("recorded", "EXPLAIN (COSTS ON, SETTINGS ON) SELECT 3"),
        ])

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_pair_pass_flags_digest_mismatch_and_invalid_arm(self):
        dyn = _FakeArm("dynamic", "dynamic", rows=[(1,)])
        rec_arm = _FakeArm("recorded", "recorded", rows=[(2,)])
        records = {}
        mismatches, invalid, driver_errors = run_pair_pass(
            [dyn, rec_arm], [(7, "SELECT 7")], _opts(samples_max=1), records)
        self.assertEqual(mismatches, [7])
        self.assertEqual(records[7]["pair"], "DIGEST_MISMATCH")
        self.assertEqual((invalid, driver_errors), (0, 0))

        bad = _FakeArm("dynamic", "dynamic", plan_catalog={})
        ok = _FakeArm("recorded", "recorded")
        records2 = {}
        mismatches2, invalid2, _ = run_pair_pass([bad, ok], [(8, "SELECT 8")], _opts(samples_max=1), records2)
        self.assertEqual((mismatches2, invalid2), ([], 1))

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_failed_warmup_and_failed_later_sample_are_counted_in_executions(self):
        # Warm-up fails on execution #2; two further samples succeed (#3, #4).
        # Ledger covers all 4 attempts -> executions must be 4, not 3.
        arm = _FakeArm("dynamic", "dynamic", fail_on_executions={2})
        rec = measure(arm, "SELECT 1", _opts(samples_max=3))
        self.assertEqual(rec["status"], "ok")
        self.assertEqual((len(rec["samples"]), rec["warmups"], rec["executions"]), (3, 0, 4))
        self.assertEqual(rec["execution"]["origin"]["range_gets"], 8)
        self.assertEqual([(a["phase"], a["status"]) for a in rec["attempts"]],
                         [("sample", "ok"), ("warmup", "timeout"), ("sample", "ok"), ("sample", "ok")])
        row = sweep_rows("c", 1, "SELECT 1", "dynamic", rec)
        self.assertEqual(row["range_get"], 2.0)

        # Later sample fails on execution #3 (after sample #1 + warm-up #2).
        arm2 = _FakeArm("dynamic", "dynamic", fail_on_executions={3})
        rec2 = measure(arm2, "SELECT 1", _opts(samples_max=3))
        self.assertTrue(rec2["status"].startswith("RUN_FAIL:"))
        self.assertEqual((len(rec2["samples"]), rec2["warmups"], rec2["executions"]), (1, 1, 3))
        self.assertEqual(rec2["execution"]["origin"]["range_gets"], 6)

    @mock.patch("tpcds_sweep.time.sleep", lambda _: None)
    def test_optional_cost_reads_cannot_hide_retries_or_completed_samples(self):
        for retry, missing, expected in [(True, 2, "pre_retry"), (False, 3, "analysis")]:
            arm = _FakeArm("dynamic", "dynamic", timeout_first=retry)
            snapshots = arm.ledgers
            hits = 0

            def read():
                nonlocal hits
                hits += 1
                if hits == missing:
                    raise RuntimeError("optional meter unavailable")
                return snapshots()

            with mock.patch.object(arm, "ledgers", side_effect=read):
                rec = measure(arm, "SELECT 1", _opts(), samples_for=(1, 2))
            self.assertEqual(rec["status"], "ok")
            self.assertTrue(rec["digest"])
            self.assertEqual(len(rec["samples"]), 1 if retry else 3)
            self.assertEqual(rec["missing_logical_phases"], [expected])
            self.assertEqual(rec["cost_origin"]["range_gets"], 2 if retry else 8)

    def test_failed_explain_retains_cost_or_marks_lost_meter(self):
        arm = _FakeArm("cold", "dynamic", raise_on_explain=_FakeTimeout("expired"))
        with mock.patch.object(arm, "ledgers", return_value=(
                {}, dict(EMPTY, whole_gets=20, head_gets=2), {}, None)):
            rec = explain_plan_arm(arm, "SELECT 1", 900)
        self.assertTrue(rec["status"].startswith("EXPLAIN_FAIL"))
        self.assertEqual(rec["cost_origin"]["whole_gets"], 20)
        with mock.patch.object(arm, "ledgers", side_effect=ConnectionError()):
            for rec in (explain_plan_arm(arm, "SELECT 1", 900), measure(arm, "SELECT 1", _opts())):
                self.assertIn("expired", rec["status"])
                self.assertIsNone(rec["cost_origin"])

    def test_plan_capture_uses_the_metered_explain_and_checks_nested_scans(self):
        sql = "SELECT 1"
        for catalog, expected in ((None, "ok"), ({}, "ARM_INVALID")):
            arm = _FakeArm("cold", "dynamic", plan_catalog=catalog)
            rec = explain_plan_arm(arm, sql, 90, capture=True)
            self.assertTrue(rec["status"].startswith(expected), rec)
            self.assertEqual(rec["sql_sha256"], hashlib.sha256(sql.encode()).hexdigest())
            self.assertEqual(rec["document"][0]["Plan"]["Node Type"], "Gather")
            self.assertEqual(rec["origin"]["whole_gets"], 3)
            self.assertEqual(arm.query_executions, 0)
            self.assertEqual(len(arm.log), 1)
            self.assertNotIn("ANALYZE", arm.log[0][2])
        plain = explain_plan_arm(_FakeArm("warm", "dynamic"), sql, 90)
        self.assertNotIn("document", plain)
        self.assertNotIn("sql_sha256", plain)

    def test_explain_plan_arm_checks_catalog_proof_and_session_stats_source(self):
        good = _FakeArm("cold", "dynamic")
        ok = explain_plan_arm(good, "SELECT 1", 900)
        self.assertEqual((ok["status"], ok["source"], ok["arm_defect"]), ("ok", "dynamic", None))

        wrong_setting = _FakeArm("cold", "dynamic", reported_source="recorded")
        bad_setting = explain_plan_arm(wrong_setting, "SELECT 1", 900)
        self.assertTrue(bad_setting["status"].startswith("ARM_INVALID:"))
        self.assertIn("session is on recorded", bad_setting["arm_defect"])

        wrong_catalog = _FakeArm("cold", "dynamic", plan_catalog={})
        bad_catalog = explain_plan_arm(wrong_catalog, "SELECT 1", 900)
        self.assertTrue(bad_catalog["status"].startswith("ARM_INVALID:"))


if __name__ == "__main__":
    unittest.main()
