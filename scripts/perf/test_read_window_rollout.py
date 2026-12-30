"""Check the evidence gates for the signed read-window comparison."""

import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from threading import Event
from unittest.mock import Mock, call, patch

from read_window_rollout import (
    MODES,
    RolloutOrigins,
    compare_native,
    compare_telemetry,
    measure,
    planned_catalog_routes,
    summarize,
)
from signed_scan_fixture import RecordedOrigins, disable_group_ranges


class ReadWindowRolloutTest(unittest.TestCase):
    @patch("read_window_rollout.admission.recorder")
    def test_receipt_records_only_the_cache_setting_sent(self, _recorder):
        for registered, expected in (
            (("lakehouse.cache_enabled", "lakehouse.cache_max_bytes"), {"lakehouse.cache_enabled": "off"}),
            (("lakehouse.cache_max_bytes_kb",), {"lakehouse.cache_max_bytes_kb": "0"}),
        ):
            with self.subTest(registered=registered):
                cursor = Mock()
                cursor.fetchall.return_value = [(name,) for name in registered]
                cursor.fetchone.return_value = ([],)
                db = Mock()
                db.cursor.return_value = nullcontext(cursor)
                report = {}

                def explain():
                    measure(Mock(), lambda: nullcontext(db), Mock(), None, {}, "off", "SELECT 1",
                            report=report, explain=True)

                explain()
                applied = dict(c.args[1] for c in cursor.execute.call_args_list
                               if len(c.args) == 2 and c.args[0].lower().startswith("select set_config"))
                for settings in (applied, report["session_settings"]):
                    cache = {k: v for k, v in settings.items() if k.startswith("lakehouse.cache_")}
                    self.assertEqual(cache, expected)

                # A shared receipt must never describe two different settings.
                report["session_settings"] = {}
                with self.assertRaisesRegex(ValueError, "session settings changed"):
                    explain()

    def test_group_controls_only_sets_registered_gucs(self):
        gap = "lakehouse.parquet_range_gap_bytes"
        threshold = "lakehouse.parquet_whole_group_threshold_bps"
        settings = {gap: "0", threshold: "10000"}
        for names in ((), (gap,), (gap, threshold)):
            with self.subTest(names=names):
                cursor = Mock()
                cursor.fetchall.return_value = [(name,) for name in names]
                with patch("signed_scan_fixture.set_guc") as set_control:
                    result = disable_group_ranges(cursor)
                self.assertEqual(cursor.execute.call_args_list[0], call("SELECT lakehouse.version()"))
                self.assertEqual(set_control.call_args_list,
                                 [call(cursor, name, settings[name]) for name in names])
                self.assertEqual(result, {name: value if name in names else None
                                          for name, value in settings.items()})

    def test_drain_finishes_inflight_body_before_counting_and_fences_late_work(self):
        entered, release = Event(), Event()

        def response(*args):
            entered.set()
            if not release.wait(5):
                raise AssertionError("test did not release the upstream response")
            return 206, [], b"body"

        origins = RolloutOrigins(None, "", {})
        with patch.object(RecordedOrigins, "object", side_effect=response) as upstream:
            with ThreadPoolExecutor(max_workers=2) as pool:
                request = pool.submit(
                    origins.object, "GET", "/lake/file.parquet", {"Range": "bytes=0-3"}
                )
                try:
                    self.assertTrue(entered.wait(5))
                    drain = pool.submit(origins.finish)
                    with origins.condition:
                        self.assertTrue(
                            origins.condition.wait_for(
                                lambda: not origins.accepting, timeout=5
                            )
                        )
                    self.assertFalse(drain.done())
                    self.assertEqual(origins.catalog("GET", "/v1/config", {})[0], 503)
                finally:
                    release.set()
                self.assertEqual(request.result(timeout=5)[0], 206)
                receipt = drain.result(timeout=5)
            upstream.assert_called_once()
        self.assertTrue(receipt["recorder_drained"])
        self.assertEqual(receipt["api_attempts"]["range_get"], 1)
        self.assertEqual(receipt["api_outcomes"], {"206": 1})
        self.assertEqual(receipt["object_body_bytes"], 4)

    def test_rejects_moved_catalog_metadata_pointer(self):
        route = "/v1/warehouse/namespaces/fixture/tables/sales"
        tables = {
            "sales": {
                "root": "s3://lake/sales",
                "catalog_route": route,
                "metadata_location": "s3://lake/sales/old.json",
            }
        }
        body = json.dumps({"metadata-location": "s3://lake/sales/new.json"}).encode()
        origins = RolloutOrigins(None, "", tables)
        with patch.object(RecordedOrigins, "catalog", return_value=(200, [], body)):
            self.assertEqual(origins.catalog("GET", route, {})[0], 409)
        receipt = origins.finish()
        self.assertEqual(receipt["catalog_drifted_routes"], [route])
        self.assertEqual(receipt["catalog_attested_routes"], [])

    def test_unaccounted_attempt_leaves_byte_coverage_unknown(self):
        origins = RolloutOrigins(None, "", {})
        with patch.object(RecordedOrigins, "object", side_effect=ValueError("read")):
            with self.assertRaises(ValueError):
                origins.object("GET", "/lake/metadata.json", {})
        receipt = origins.finish()
        self.assertFalse(receipt["object_bytes_complete"])
        self.assertEqual(receipt["object_attempts_without_outcome"], 1)

    def test_partial_and_different_telemetry_are_distinct_from_wire_parity(self):
        event = {
            "storage": {
                "scoped_s3": {
                    "operations": {
                        "range_get": {"http_2xx": 1},
                        "other": {"http_2xx": 0},
                    },
                    "attempts": 1,
                    "intervals_complete": True,
                }
            },
            "coverage": {"parallel_plan": False},
        }
        result = {
            "status": "ok",
            "reader_event": event,
            "api_attempts": {"range_get": 1},
        }
        self.assertEqual(compare_telemetry(result), "matched")
        result["api_attempts"]["range_get"] = 2
        self.assertEqual(compare_telemetry(result), "different")
        event["storage"]["scoped_s3"]["intervals_complete"] = False
        self.assertEqual(compare_telemetry(result), "incomplete")
        result["reader_event"] = None
        self.assertEqual(compare_telemetry(result), "unavailable")

    def test_summary_requires_complete_consistent_results(self):
        runs = [
            {
                "pair": 1,
                "mode": mode,
                "status": "ok",
                "rows": 1,
                "digest": "result",
                "seconds": 1.0,
                "first_row_seconds": 0.5,
                "api_attempts": {"range_get": 1, "whole_get": 0, "head": 0, "list": 0},
                "object_body_bytes": 42,
            }
            for mode in MODES
        ]
        self.assertEqual(summarize(runs[:-1], 1)["status"], "incomplete")
        self.assertEqual(
            summarize(runs[1:], 1, ("auto", "budgeted"))["status"], "arm_match"
        )
        self.assertEqual(
            summarize(runs[-1:], 1, ("budgeted",))["status"], "single_mode"
        )
        self.assertEqual(summarize(runs, 1)["status"], "arm_match")
        for run in runs:
            run["native_comparison"] = "matched"
        self.assertEqual(summarize(runs, 1)["status"], "native_match")
        runs[0]["native_comparison"] = "result_mismatch"
        self.assertEqual(summarize(runs, 1)["status"], "result_mismatch")

    def test_native_oracle_must_cover_both_observed_tables(self):
        result = {
            "status": "ok",
            "rows": 1,
            "digest": "result",
            "catalog_attested_routes": ["/first", "/second"],
        }
        native = {
            "status": "matched_binding",
            "rows": 1,
            "digest": "result",
            "catalog_routes": ["/first"],
        }
        self.assertEqual(compare_native(result, native, set()), "missing_input_binding")
        native["catalog_routes"].append("/second")
        self.assertEqual(
            compare_native(result, native, {"/planned"}), "missing_input_binding"
        )
        self.assertEqual(compare_native(result, native, set()), "matched")

    def test_unnamed_foreign_scan_keeps_native_binding_unresolved(self):
        plan = {
            "Node Type": "Result",
            "Plans": [
                {"Node Type": "Foreign Scan", "Relation Name": "sales"},
                {
                    "Node Type": "Aggregate",
                    "Plans": [{"Node Type": "Foreign Scan", "Lakehouse count": "on"}],
                },
            ],
        }
        routes = set(
            planned_catalog_routes(plan, {"sales": {"catalog_route": "/sales"}})
        )
        self.assertEqual(routes, {None, "/sales"})
        result = {"status": "ok", "catalog_attested_routes": ["/sales"]}
        native = {"status": "matched_binding", "catalog_routes": ["/sales"]}
        self.assertEqual(
            compare_native(result, native, routes), "unresolved_planned_input"
        )
