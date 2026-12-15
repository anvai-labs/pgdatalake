"""Local Linux measurement and full-cycle refusal controls for 01k."""
from contextlib import ExitStack
from functools import partial
from importlib.util import find_spec
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

available = sys.platform == "linux" and find_spec("duckdb") and find_spec("pyarrow")
if available:
    import published_join as join
    import published_join_resources as resources


@unittest.skipUnless(available, "needs Linux, DuckDB and PyArrow")
class Resources(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)
        self.cases = join.fixture(self.root, "unique", 2)

    def test_transfer_boundaries(self):
        scratch = self.root / "spill"
        source = self.cases[0].files[0].path
        write = dict(op="WRITE", path=str(scratch / "f"), bytes="12", pos="0")
        read = dict(write, op="READ", path=str(source), bytes="7")
        totals = resources.transfers([write, write, dict(write, op="READ"), read], scratch, {source})
        self.assertEqual(totals, dict(write_bytes=24, read_bytes=12, parquet_bytes=7))
        for event in (dict(write, path=str(self.root / "spill2/f")), dict(write, bytes="-1"),
                      dict(read, op="WRITE"), dict(read, op="COPY"), dict(read, bytes="1.2")):
            with self.subTest(event=event), self.assertRaises(ValueError):
                resources.transfers([read, event], scratch, {source})
        with self.assertRaises(ValueError):
            resources.transfers([write], scratch, {source})

    def test_real_spill_and_refusal_cleanup(self):
        for allowance in (0, 256):
            logs = []
            path = self.cases[0].files[0].path
            try:
                with ExitStack() as stack:
                    observer = partial(resources.observe, logs=logs)
                    db, = join.connections(stack, "serial", False, allowance, observer)
                    db.execute("SET memory_limit='24MiB'")
                    db.execute("SELECT sum(v) FROM read_parquet(?)", [str(path)]).fetchone()
                    db.execute("CREATE TEMP TABLE t AS SELECT i, hash(i) h FROM range(2000000) r(i)")
                    db.execute("SELECT sum(h) FROM t").fetchone()
            except join.duckdb.OutOfMemoryException:
                self.assertEqual(allowance, 0)
            else:
                self.assertEqual(allowance, 256)
            (scratch, events), = logs
            log = resources.transfers(events, scratch, {path})
            self.assertGreater(log["parquet_bytes"], 0)
            for key in ("read_bytes", "write_bytes"):
                if allowance:
                    self.assertGreater(log[key], 0)
                else:
                    self.assertEqual(log[key], 0)

    def test_one_log_per_engine_and_fresh_child(self):
        for shared in (True, False):
            result, = resources.cycle(self.cases, "ordinary", "weighted", shared, 0)
            self.assertEqual(len(result["owners"]), 1 if shared else 2)
            self.assertGreater(result["peak_rss_bytes"], 0)
            self.assertGreater(result["elapsed_ns"], 0)
            self.assertEqual([r["answer"] for r in result["results"]], [c.expected for c in self.cases])

    def test_only_capacity_can_replay_once(self):
        refused = dict(results=None, failed_phase="compact")
        complete = dict(results=[dict(phase=c.phase, answer=c.expected) for c in self.cases],
                        failed_phase=None)
        for last in (complete, refused):
            with patch.object(resources, "isolated", side_effect=[refused.copy(), last.copy()]) as run:
                records = resources.cycle(self.cases, "files", "weighted", False, 256)
                self.assertEqual([r["strategy"] for r in records], ["files", "ordinary"])
                self.assertIsNone(records[0]["results"])
                self.assertEqual([call.args for call in run.call_args_list],
                                 [(self.cases, s, "weighted", False, 256) for s in ("files", "ordinary")])
        with patch.object(resources, "isolated", return_value=refused.copy()) as run:
            self.assertEqual(len(resources.cycle(self.cases, "ordinary", "alternate", True, 0)), 1)
            run.assert_called_once()
        rows = complete["results"]
        for bad in (dict(refused, results=rows[:3]), dict(refused, failed_phase="unknown"),
                    dict(complete, results=rows[:-1]), dict(complete, results=rows[::-1]),
                    dict(complete, results=[dict(rows[0], answer=(0, 0, None)), *rows[1:]])):
            with patch.object(resources, "isolated", return_value=bad) as run, self.assertRaises(ValueError):
                resources.cycle(self.cases, "files", "alternate", True, 0)
            run.assert_called_once()
        with patch.object(resources, "isolated", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            resources.cycle(self.cases, "files", "alternate", True, 0)

    def test_drift_stops_recovery(self):
        def drift(*args):
            self.cases[0].files[0].path.write_bytes(b"changed")
            return dict(results=None, failed_phase="compact")

        with patch.object(resources, "isolated", side_effect=drift) as run, self.assertRaisesRegex(ValueError, "drift"):
            resources.cycle(self.cases, "maintained", "alternate", True, 256)
        run.assert_called_once()

    def test_drift_on_final_success_and_before_start(self):
        def drift(*args):
            self.cases[-1].files[0].path.write_bytes(b"changed")
            return dict(results=[dict(phase=c.phase, answer=c.expected) for c in self.cases],
                        failed_phase=None)

        with patch.object(resources, "isolated", side_effect=drift) as run:
            for _ in range(2):
                with self.assertRaisesRegex(ValueError, "drift"):
                    resources.cycle(self.cases, "ordinary", "alternate", False, 256)
            run.assert_called_once()

    def test_zero_limit_rejects_reported_traffic(self):
        def simulated_run(*args, observe, **kwargs):
            scratch = self.root / "scratch"
            events = [dict(op="WRITE", path=str(scratch / "f"), bytes="1"),
                      dict(op="READ", path=str(self.cases[0].files[0].path), bytes="1")]
            observe.keywords["logs"].append((scratch, events))
            raise join.CapacityFailure("cold")

        with patch.object(join, "replay", simulated_run), self.assertRaisesRegex(ValueError, "scratch"):
            resources.attempt(self.cases, "maintained", "weighted", True, 0)

    def test_each_owner_must_cover_assigned_paths(self):
        original = resources.transfers

        def lose_source(events, *args, **kwargs):
            return original((ev for ev in events if Path(ev["path"]).name != "rewrite.parquet"),
                            *args, **kwargs)

        with patch.object(resources, "transfers", lose_source):
            for shared in (True, False):
                with self.assertRaisesRegex(ValueError, "missing Parquet"):
                    resources.attempt(self.cases, "ordinary", "weighted", shared, 0)

    def test_unexpected_open_and_close_are_invalid(self):
        source = self.cases[0].files[0].path
        read = dict(op="READ", path=str(source), bytes="1")
        for op in ("OPEN", "CLOSE"):
            with self.subTest(op=op), self.assertRaises(ValueError):
                resources.transfers([read, dict(path="/outside/table", op=op)],
                                    self.root / "spill", {source})

    def test_refusal_allows_only_incomplete_phase_to_be_partial(self):
        def read(f):
            return dict(op="READ", path=str(f.path), bytes="1")

        parts = join.assign(self.cases[0].files, "alternate")
        logs = [(self.root / str(i), [read(f) for f in part]) for i, part in enumerate(parts)]
        resources.owner_totals(logs, self.cases, "alternate", False, "rewrite")
        with self.assertRaisesRegex(ValueError, "missing Parquet"):
            resources.owner_totals(logs, self.cases, "alternate", False, "compact")
        for extra in (parts[1][0], self.cases[-1].files[0]):
            logs[0][1].append(read(extra))
            with self.assertRaisesRegex(ValueError, "unexpected"):
                resources.owner_totals(logs, self.cases, "alternate", False, "rewrite")
            logs[0][1].pop()

    def test_single_owner_modes_on_one_assignment(self):
        for mode in ("serial", "engine"):
            with self.subTest(mode=mode):
                record = resources.attempt(self.cases[3:4], "files", mode, False, 0)
                owner, = record["owners"]
                self.assertGreater(owner["parquet_bytes"], 0)
                self.assertEqual(record["results"][0]["answer"], self.cases[3].expected)

    def test_compacted_assignment_keeps_an_idle_owner_log(self):
        compact = self.cases[-2]
        self.assertEqual(len(compact.files), 1)
        for mode in ("alternate", "weighted"):
            with self.subTest(mode=mode):
                record = resources.attempt([compact], "files", mode, False, 0)
                busy, idle = record["owners"]
                self.assertGreater(busy["parquet_bytes"], 0)
                self.assertEqual(idle, dict(write_bytes=0, read_bytes=0, parquet_bytes=0))
                self.assertEqual(record["results"][0]["answer"], compact.expected)

    def test_idle_exception_requires_an_assignment_and_every_log(self):
        empty = self.root / "unused", []
        read = dict(op="READ", path=str(self.cases[-2].files[0].path), bytes="1")
        busy = self.root / "busy", [read]
        with self.assertRaises(ValueError):
            resources.owner_totals([empty, empty], [], "weighted", False, None)
        with self.assertRaisesRegex(ValueError, "missing engine log"):
            resources.owner_totals([busy], self.cases[-2:], "weighted", False, None)
        with self.assertRaisesRegex(ValueError, "unexpected"):
            resources.owner_totals([busy, busy], self.cases[-2:], "weighted", False, None)
        with self.assertRaisesRegex(ValueError, "missing Parquet"):
            resources.owner_totals([empty, empty], self.cases[-2:], "weighted", False, "compact")
