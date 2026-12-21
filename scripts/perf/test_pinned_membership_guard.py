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

    def __init__(self, requests, *, timeout_arm=None, wrong_arm=None):
        self.requests = requests
        self.timeout_arm = timeout_arm
        self.wrong_arm = wrong_arm

    def execute(self, statement):
        self.statement = statement
        if statement == self.timeout_arm:
            raise StatementTimeout()
        if not statement.startswith("EXPLAIN"):
            self.requests.append((None, "GET", "/object", None, 206, True, 1))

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
