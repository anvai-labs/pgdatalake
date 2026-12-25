"""Host memory, independent scratch, drain and late overrun checks."""
from concurrent.futures import ThreadPoolExecutor
from importlib.util import find_spec
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

available = sys.platform == "linux" and find_spec("duckdb") and find_spec("pyarrow")
if available:
    import published_join_admission as host
    import published_join_resources as resources
    import published_join as join


@unittest.skipUnless(available, "needs Linux, DuckDB and PyArrow")
class Admission(unittest.TestCase):
    def test_shared_charge_until_last_holder_and_drain(self):
        budget = host.Budget(memory=100, drain=20, scratch=10, jobs=3)
        common = host.Backing(60)
        with budget.retain(common), budget.job(20, 10):
            with budget.retain(common):
                self.assertEqual(budget.usage(), (80, 10, 1))
            self.assertEqual(budget.usage(), (80, 10, 1))
            with self.assertRaises(host.Refused):
                with budget.job(1, 0):
                    self.fail("spent the drain reserve")
        self.assertEqual(budget.usage(), (0, 0, 0))
        with budget.retain(common):
            with self.assertRaises(host.Refused):
                with budget.retain(host.Backing(60)):
                    self.fail("coalesced unrelated backing")

    def test_races_and_exception_cleanup(self):
        for memory, scratch, jobs in ((85, 100, 8), (200, 10, 8), (200, 100, 2)):
            budget = host.Budget(memory=memory, drain=5, scratch=scratch, jobs=jobs)
            barrier = Barrier(8, timeout=10)

            def compete():
                try:
                    with budget.job(40, 5):
                        barrier.wait()
                        raise RuntimeError("cancel")
                except host.Refused:
                    barrier.wait()
                    return False
                except RuntimeError as err:
                    self.assertEqual(str(err), "cancel")
                    return True

            with ThreadPoolExecutor(8) as pool:
                self.assertEqual(sum(f.result() for f in [pool.submit(compete) for _ in range(8)]), 2)
            self.assertEqual(budget.usage(), (0, 0, 0))

    def test_invalid_limits(self):
        for limits in [(10, 11, 0, 1), (10, -1, 0, 1), (10, 0, -1, 1), (10, 0, 0, False)]:
            with self.assertRaises(ValueError):
                host.Budget(*limits)
        budget = host.Budget(10, 0, 0, 1)
        for invalid in (True, -1, 0, 1.5):
            with self.assertRaises(ValueError):
                host.Backing(invalid)
            with self.assertRaises(ValueError), budget.job(invalid, 0):
                self.fail()
        with self.assertRaises(ValueError), budget.job(1, -1):
            self.fail()
        self.assertEqual(budget.usage(), (0, 0, 0))

    def test_peak_overrun_stops_delivery_and_retry(self):
        with TemporaryDirectory() as tmp:
            cases = join.fixture(Path(tmp), "unique", 1)
            rows = [dict(phase=c.phase, answer=c.expected) for c in cases]
            for results, failed in ((rows, None), (None, "compact")):
                attempt = dict(peak_rss_bytes=101, results=results, failed_phase=failed)
                with patch.object(resources, "isolated", return_value=attempt) as run:
                    entry, = resources.cycle(cases, "files", "weighted", False, 0, peak_limit=100)
                run.assert_called_once()
                self.assertTrue(entry["overrun"])
                self.assertIsNone(entry["results"])
                self.assertEqual(entry["peak_rss_bytes"], 101)
            with patch.object(resources, "isolated", return_value=dict(
                    peak_rss_bytes=100, results=rows, failed_phase=None)):
                entry, = resources.cycle(cases, "ordinary", "weighted", True, 0, peak_limit=100)
                self.assertEqual(entry["results"], rows)

    def test_one_child_per_slot_then_retry_refused_job(self):
        with TemporaryDirectory() as tmp:
            cases = join.fixture(Path(tmp), "unique", 2)
            budget = host.Budget(500, 50, 256 * host.MIB, 2)
            with budget.retain(host.Backing(50)):
                def run(*args, **kwargs):
                    self.assertEqual(budget.usage(), (350, 256 * host.MIB, 1))
                    self.assertEqual(kwargs["peak_limit"], 300)
                    return [dict(results=[1], peak_rss_bytes=90, overrun=False)]

                with patch.object(resources, "cycle", run):
                    events = host.pair(budget, cases, private=300, scratch_mib=256)
                self.assertEqual(budget.usage(), (50, 0, 0))
            self.assertEqual(len(events), 3)
            first, second, retry = events
            self.assertEqual([first["wave"], second["wave"], retry["wave"]], [1, 1, 2])
            refused, = [e for e in events if e["attempts"] is None]
            self.assertEqual(retry["job"], refused["job"])
            self.assertIsNotNone(retry["attempts"])

    def test_retry_must_recheck_peak_and_suppress_results(self):
        with TemporaryDirectory() as tmp:
            cases = join.fixture(Path(tmp), "unique", 2)
            complete = [dict(phase=c.phase, answer=c.expected) for c in cases]
            refused = dict(results=None, peak_rss_bytes=10, failed_phase="compact")
            over = dict(results=complete, peak_rss_bytes=101, failed_phase=None)
            with patch.object(resources, "isolated", side_effect=[refused, over]) as run:
                first, retry = resources.cycle(cases, "files", "weighted", False, 0, peak_limit=100)
                self.assertEqual(run.call_count, 2)
                self.assertFalse(first["overrun"])
                self.assertTrue(retry["overrun"])
                self.assertIsNone(retry["results"])
            for bad_peak in (0, -1, True, 50.0):
                with patch.object(resources, "isolated", return_value=dict(over, peak_rss_bytes=bad_peak)):
                    with self.assertRaisesRegex(ValueError, "invalid child peak"):
                        resources.cycle(cases, "ordinary", "weighted", True, 0, peak_limit=100)
            with patch.object(resources, "isolated") as run, self.assertRaises(ValueError):
                resources.cycle(cases, "files", "weighted", False, 0, peak_limit=True)
            run.assert_not_called()

    def test_both_refused_never_start_or_lose_credits(self):
        budget = host.Budget(100, 20, 0, 2)
        with patch.object(resources, "cycle") as run:
            events = host.pair(budget, [], private=90, scratch_mib=0)
            run.assert_not_called()
        self.assertEqual([e["wave"] for e in events], [1, 1, 2, 2])
        self.assertTrue(all(e["attempts"] is None for e in events))
        self.assertEqual(budget.usage(), (0, 0, 0))

    def test_coordinator_overrun_blocks_first_launch_and_receipt(self):
        for readings in ([513 * host.MIB], [1, 513 * host.MIB]):
            with TemporaryDirectory() as tmp, patch.object(resources, "peak_rss", side_effect=readings), \
                    patch.object(host, "pair") as jobs:
                with self.assertRaisesRegex(ValueError, "coordinator"):
                    host.measure(Path(tmp), 2)
                self.assertEqual(jobs.call_count, len(readings) - 1)

    def test_real_concurrent_children_and_file_coverage(self):
        with TemporaryDirectory() as tmp:
            cases = join.fixture(Path(tmp), "unique", 2)
            budget = host.Budget(2048 * host.MIB, 0, 0, 2)
            events = host.pair(budget, cases, private=1024 * host.MIB, scratch_mib=0)
            self.assertEqual(budget.usage(), (0, 0, 0))
        self.assertEqual([e["job"] for e in events], ["maintained", "files"])
        for event in events:
            attempt, = event["attempts"]
            self.assertFalse(attempt["overrun"])
            self.assertEqual(len(attempt["owners"]), 1 if event["job"] == "maintained" else 2)
            self.assertEqual([r["answer"] for r in attempt["results"]], [c.expected for c in cases])
