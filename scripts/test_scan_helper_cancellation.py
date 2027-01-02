"""Exercise scan mode and cancellation checks without PostgreSQL."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

FIXTURES = Path(__file__).resolve().parents[1] / "src/test/lakehouse/fixtures"
with patch.object(sys, "path", [str(FIXTURES), *sys.path]):
    import scan_helper_checks as checks


IDLE = ["41", "43"]
EXTRA = IDLE + ["44"]
QUERY = "EXPLAIN (ANALYZE) SELECT score FROM events"
TIMEOUT = "SET statement_timeout = '300ms'"
RESET = "RESET statement_timeout"


class ScanMode(unittest.TestCase):
    @staticmethod
    def gather(launched, kind="Foreign Scan", shared=True):
        scan = {"Node Type": kind, "Parallel Aware": shared, "Actual Loops": 1}
        if kind == "Foreign Scan":
            scan["Lakehouse table"] = "demo.events"
        if kind == "Custom Scan":
            scan["Custom Plan Provider"] = "LakehouseManagedScan"
        return {"Node Type": "Gather", "Workers Planned": 2, "Workers Launched": launched, "Plans": [scan]}

    def test_unrelated_workers_do_not_count(self):
        plan = {"Node Type": "Append", "Plans": [self.gather(2, "Seq Scan"), self.gather(0)]}
        with self.assertRaisesRegex(AssertionError, "no worker.*scan"):
            checks.happened([{"Plan": plan}], "workers")
        self.assertTrue(checks.happened([{"Plan": self.gather(1)}], "workers"))

    def test_only_executed_lakehouse_inputs_count(self):
        for kind, key in (("Foreign Scan", "Lakehouse table"), ("Custom Scan", "Custom Plan Provider")):
            plan = self.gather(1, kind)
            scan = plan["Plans"][0]
            self.assertTrue(checks.happened([{"Plan": plan}], "workers"))
            for change in ({"Actual Loops": 0}, {"Parent Relationship": "InitPlan"}, {"Parent Relationship": "SubPlan"}):
                with self.subTest(kind=kind, change=change), self.assertRaises(AssertionError):
                    checks.happened([{"Plan": {**plan, "Plans": [{**scan, **change}]}}], "workers")
            del scan[key]
            with self.subTest(kind=kind), self.assertRaises(AssertionError):
                checks.happened([{"Plan": plan}], "workers")

    def test_only_an_empty_answer_can_decline_a_scan_below_a_false_guard(self):
        plan = self.gather(1)
        scan = plan["Plans"][0]
        scan["Actual Loops"] = 0
        gate = {"Node Type": "Result", "One-Time Filter": "($1 <> 0)", "Actual Rows": 0,
                "Actual Loops": 1, "Plans": [scan]}
        plan["Plans"] = [gate]
        with self.assertRaises(AssertionError):
            checks.happened([{"Plan": plan}], "workers")
        self.assertFalse(checks.happened([{"Plan": plan}], "workers", checks.NO_ROW))
        plan["Plans"] = [scan, {**gate, "Plans": []}]
        with self.assertRaises(AssertionError):
            checks.happened([{"Plan": plan}], "workers", checks.NO_ROW)

    def test_parallel_outer_does_not_prove_a_parallel_inner(self):
        outer = self.gather(1, "Seq Scan")
        inner = self.gather(0, shared=False)["Plans"][0]
        join = {"Node Type": "Nested Loop", "Plans": [outer, inner]}
        reason = ("parallel local input",)
        self.assertFalse(checks.happened([{"Plan": join}], "workers", reason))
        outer["Plans"][0]["Actual Loops"] = 0
        with self.assertRaises(AssertionError):
            checks.happened([{"Plan": join}], "workers", reason)

    def test_no_plan_and_no_launch_have_distinct_diagnostics(self):
        with self.assertRaisesRegex(AssertionError, "CPUs"):
            checks.happened([{"Plan": self.gather(0)["Plans"][0]}], "workers")
        with self.assertRaisesRegex(AssertionError, "worker slots"):
            checks.happened([{"Plan": self.gather(0)}], "workers")


class Cancellation(unittest.TestCase):
    def exercise(self, observations, grants=(2, 2), vanished=False):
        events = []
        grants = iter(grants)
        observations = iter(observations)
        enabled = True

        def run(sql, state="00000"):
            nonlocal enabled
            if sql == "SELECT pg_backend_pid()":
                return ["41"]
            if sql.startswith("SET lakehouse.scan_helpers"):
                enabled = sql.endswith(" = 2")
            if sql == QUERY and enabled:
                events.append("grant")
                return ["Lakehouse Helpers Requested: 2",
                        f"Lakehouse Helpers Started: {next(grants)}"]
            if "pg_sleep" in sql:
                self.assertTrue(enabled)
                events.append(state)
            else:
                events.append(sql)
            return []

        def listdir(path):
            self.assertEqual(str(path), "/proc/41/task")
            events.append("tasks")
            return next(observations)

        def status(path):
            tid = path.parent.name
            if vanished and tid == "44":
                raise ProcessLookupError
            return f"Name:\ttask-{tid}\nState:\tS (sleeping)\nSigBlk:\t00000000000000ab\n"

        with patch.object(checks.os, "listdir", listdir), patch.object(Path, "read_text", status):
            checks.check_cancellation(run, QUERY, 2, 2)
        return events

    def test_serial_baseline_then_immediate_checks_and_grants(self):
        events = self.exercise([IDLE, IDLE[::-1], IDLE, IDLE])
        self.assertEqual(events, [
            "SET lakehouse.scan_helpers = 0", QUERY, "SET lakehouse.scan_helpers = 2", "tasks",
            TIMEOUT, "57014", RESET, "tasks", "tasks", "grant",
            TIMEOUT, "57014", RESET, "tasks", "grant",
        ])

    def test_extra_task_after_first_timeout(self):
        with self.assertRaises(AssertionError) as error:
            self.exercise([IDLE, EXTRA, EXTRA, EXTRA])
        for part in ("iteration=1", "sample=1", "baseline_count=2", "observed_count=3",
                     "added=[44]", "removed=[]", "leader=41", "task-43", "task-44", "SigBlk=0xab"):
            self.assertIn(part, str(error.exception))

    def test_disappearing_task_still_counts(self):
        with self.assertRaisesRegex(AssertionError, r"sample=1.*added=\[44\].*ProcessLookupError"):
            self.exercise([IDLE, EXTRA, IDLE, IDLE], vanished=True)

    def test_missing_task_on_second_sample(self):
        with self.assertRaisesRegex(AssertionError, r"iteration=1 sample=2.*removed=\[43\]"):
            self.exercise([IDLE, IDLE, ["41"], IDLE])

    def test_equal_count_replacement_on_second_timeout(self):
        with self.assertRaisesRegex(AssertionError, r"iteration=2.*added=\[44\] removed=\[43\]"):
            self.exercise([IDLE, IDLE, IDLE, ["41", "44"]])

    def test_full_grant_required_after_each_timeout(self):
        for iteration, grants in enumerate(((1, 2), (2, 1)), 1):
            with self.subTest(iteration=iteration):
                with self.assertRaisesRegex(AssertionError, f"iteration={iteration}.*expected=2 started=1"):
                    self.exercise([IDLE] * 4, grants)


if __name__ == "__main__":
    unittest.main()
