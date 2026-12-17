"""Local 01k relational controls. Run with the pinned optional dependencies."""
from contextlib import ExitStack
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

if find_spec("duckdb") and find_spec("pyarrow"):
    import published_join as probe


@unittest.skipUnless(find_spec("duckdb") and find_spec("pyarrow"), "needs DuckDB and PyArrow")
class PublishedJoin(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)

    def test_median_range_reports_the_true_median(self):
        # RULES §10: three rounds give a median and a range, no tail.
        self.assertEqual(probe.median_range_ms([1e6, 3e6]), [2.0, 1.0, 3.0])
        self.assertEqual(probe.median_range_ms([5e6, 1e6, 9e6]), [5.0, 1.0, 9.0])

    def test_assignments_and_coverage(self):
        files = probe.fixture(self.root, "hot", 2)[0].files
        for mode, loads in [("serial", [104]), ("alternate", [100, 4]), ("weighted", [49, 55])]:
            lanes = probe.assign(files, mode)
            self.assertEqual(sorted(sum(f.rows for f in lane) // 2 for lane in lanes), sorted(loads))
            self.assertCountEqual([f for lane in lanes for f in lane], files)
        with self.assertRaises(ValueError):
            probe.assign(files + (files[0],), "weighted")
        with self.assertRaises(ValueError):
            probe.assign(files, "random")

    def test_bag_and_nulls(self):
        a = probe.write(self.root, "a", [(7, 5), (7, None), (None, 9)])
        b = probe.write(self.root, "b", [(7, -2), (8, None), (7, 99)])
        files = (a, replace(b, deleted=2))
        for keys, expected in [((7, 7, 8, None), (7, 4, 6)),
                               ((8,), (1, 0, None)), ((), (0, 0, None))]:
            case = probe.Case("bag", files, keys, 1, expected)
            for strategy in probe.STRATEGIES:
                result, = probe.replay([case], strategy, "weighted")
                self.assertEqual(result["answer"], expected)

    def test_partial_sql_types(self):
        f = probe.write(self.root, "types", [(7, 5), (8, None)])
        for strategy in probe.STRATEGIES:
            with probe.duckdb.connect(config={"threads": 1}) as db:
                lane = probe.Lane(db, strategy)
                for keys in [(7, 7), (8,), ()]:
                    with self.subTest(strategy=strategy, keys=keys):
                        lane.run([f], keys, 1)
                        self.assertEqual([str(field[1]) for field in db.description],
                                         ["BIGINT", "BIGINT", "HUGEINT"])

    def test_full_matrix_and_invalidation(self):
        cases = probe.fixture(self.root, "unique", 3)
        for mode in probe.MODES:
            for strategy in probe.STRATEGIES:
                rows = probe.replay(cases, strategy, mode)
                self.assertEqual([r["answer"] for r in rows], [c.expected for c in cases])
                if strategy == "files":
                    self.assertEqual([r["scanned_files"] for r in rows], [8, 0, 0, 1, 1, 1, 1])
                if strategy == "maintained" and mode == "engine":
                    self.assertEqual([r["scanned_files"] for r in rows], [8, 0, 0, 8, 8, 1, 1])
        cases[0].files[0].path.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "drift"):
            probe.verify(cases)

    def test_pressure_owners_and_scratch(self):
        def settings(conn):
            return conn.execute(
                "SELECT current_setting('threads'), current_setting('memory_limit'),"
                "current_setting('max_temp_directory_size'), current_setting('temp_directory')"
            ).fetchone()

        for shared in (False, True):
            for scratch in (0, 256):
                with self.subTest(shared=shared, scratch=scratch), ExitStack() as stack:
                    a, b = probe.connections(stack, "weighted", shared, scratch)
                    limits = (2, "128.0 MiB") if shared else (1, "64.0 MiB")
                    disk = ("256.0 MiB" if shared else "128.0 MiB") if scratch else "0 bytes"
                    self.assertEqual(settings(a)[:3], (*limits, disk))
                    self.assertEqual(settings(b)[:3], (*limits, disk))
                    self.assertEqual(settings(a)[3] == settings(b)[3], shared)
                    a.execute("SET memory_limit='63MiB'")
                    self.assertEqual(settings(b)[1] == "63.0 MiB", shared)
                    for db in (a, b):
                        db.execute("CREATE TEMP TABLE private_state(x int)")

    def test_pressure_matrix_and_failed_phase(self):
        receipt = probe.measure(self.root, 2, 1, pressure=True)
        samples = receipt["samples"]
        self.assertEqual(len(samples), 24)
        self.assertEqual(len({(s["strategy"], s["mode"], s["shared"], s["scratch_mib"])
                              for s in samples}), 24)
        for sample in samples:
            self.assertEqual(len(sample["results"]), 7)
            self.assertIsNone(sample["failed_phase"])

        run = probe.Lane.run

        def reject_compaction(lane, files, *args):
            if files and files[0].path.stem == "compact":
                raise probe.duckdb.OutOfMemoryException("pressure")
            return run(lane, files, *args)

        (self.root / "retry").mkdir()
        with patch.object(probe.Lane, "run", reject_compaction):
            result = probe.measure(self.root / "retry", 2, 1, pressure=True)
        self.assertTrue(all(s["results"] is None and s["failed_phase"] == "compact"
                            for s in result["samples"]))

    def test_capacity_refusal_cannot_hide_invalid_sibling(self):
        case = probe.fixture(self.root, "unique", 2)[0]

        def fail(_lane, files, *_args):
            if files[0] == case.files[0]:
                raise probe.duckdb.OutOfMemoryException("pressure")
            raise ValueError("bad sibling")

        with patch.object(probe.Lane, "run", fail), self.assertRaisesRegex(ValueError, "bad sibling"):
            probe.replay([case], "files", "alternate", shared=True)

    def test_wrong_answer_aborts(self):
        case = probe.fixture(self.root, "repeated", 2)[0]
        with self.assertRaises(AssertionError):
            probe.replay([replace(case, expected=(-1, 0, None))], "ordinary", "serial")


if __name__ == "__main__":
    unittest.main()
