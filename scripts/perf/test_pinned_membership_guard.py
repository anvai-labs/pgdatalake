"""Exercise partial scale-qualification receipts without a live rig."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import psycopg2

import pinned_membership_guard as bench


class StatementTimeout(psycopg2.errors.QueryCanceled):
    diag = SimpleNamespace(message_primary="canceling statement due to statement timeout")
    pgcode = "57014"


class Cursor:
    description = [SimpleNamespace(type_code=20)]

    def __init__(self, requests, *, timeout_arm=None, wrong_arm=None, retry_arm=None):
        self.requests = requests
        self.timeout_arm = timeout_arm
        self.wrong_arm = wrong_arm
        self.retry_arm = retry_arm

    def execute(self, statement):
        self.statement = statement
        if statement == self.retry_arm:
            self.requests.append((None, "GET", "/bucket/object", None, 503, True, 12))
            self.requests.append((None, "GET", "/bucket/object", None, 206, True, 1))
        if statement == self.timeout_arm:
            raise StatementTimeout()
        if not statement.startswith("EXPLAIN"):
            self.requests.append((None, "GET", "/bucket/object", None, 206, True, 1))

    def fetchall(self):
        return [(2 if self.statement == self.wrong_arm else 1,)]

    def fetchone(self):
        return [[{"Plan": {"Node Type": "Result"}}]]


class GuardReceipt(unittest.TestCase):
    def collect(self, cur):
        return bench.collect(cur, cur.requests, {"grouped": "grouped", "guard": "guard"},
                             bench.result_digest([(1,)]), [20], False)

    def test_control_timeout_preserves_guard_measurements_and_profile_timeout(self):
        with patch.object(bench, "plan_evidence", side_effect=StatementTimeout()):
            case = self.collect(Cursor([], timeout_arm="grouped"))
        self.assertEqual(case["samples"][0]["status"], "timeout")
        self.assertEqual(case["samples"][0]["sqlstate"], "57014")
        timed = [s for s in case["samples"] if not s["warmup"]]
        self.assertEqual([(s["arm"], s["status"]) for s in timed], [("guard", "matched")] * 3)
        self.assertEqual(case["plans"]["guard"]["status"], "timeout")
        self.assertIn("grouped", case["estimates_for_retired_arms"])

    def test_mismatch_preserves_result_and_other_arm(self):
        with patch.object(bench, "plan_evidence", return_value={"producer_rows": [3]}):
            case = self.collect(Cursor([], wrong_arm="guard"))
        failed, = [s for s in case["samples"] if s["status"] != "matched"]
        self.assertEqual(failed["actual_digest"], bench.result_digest([(2,)])[1])
        self.assertEqual(failed["gets"], 1)
        self.assertEqual(case["plans"]["grouped"]["status"], "matched")

    def test_failed_response_and_retry_are_preserved_on_match_and_timeout(self):
        for timeout in (None, "grouped"):
            with self.subTest(timeout=timeout), patch.object(bench, "plan_evidence", return_value={
                    "producer_rows": [3], "one_time_filters": ["test"]}):
                case = self.collect(Cursor([], timeout_arm=timeout, retry_arm="grouped"))
                entry = case["samples"][0]
                entries = entry["responses_before_error" if timeout else "observed_responses"]
                self.assertEqual([(r["operation"], r["http_status"], r["count"], r["response_bytes"])
                                  for r in entries], [("GET", 206, 1 if timeout else 2, 1 if timeout else 2),
                                                      ("GET", 503, 1, 12)])
                self.assertEqual(entry["status"], "timeout" if timeout else "matched")
                if not timeout:
                    self.assertEqual(entry["io_status"], "incomplete")

    def test_object_response_classes(self):
        paths = ("/bucket", "/bucket/?list-type=2", "/bucket?location", "/bucket/key")
        observed = [(None, "GET", path, None, 200, True, 3) for path in paths]
        self.assertEqual([(r["operation"], r["count"]) for r in bench.response_coverage(observed)],
                         [("GET", 1), ("LIST", 2), ("other GET", 1)])
