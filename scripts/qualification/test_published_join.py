"""Local 01k relational controls. Run with the pinned optional dependencies."""
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

if find_spec("duckdb") and find_spec("pyarrow"):
    import published_join as probe


@unittest.skipUnless(find_spec("duckdb") and find_spec("pyarrow"), "needs DuckDB and PyArrow")
class PublishedJoin(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)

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

    def test_wrong_answer_aborts(self):
        case = probe.fixture(self.root, "repeated", 2)[0]
        with self.assertRaises(AssertionError):
            probe.replay([replace(case, expected=(-1, 0, None))], "ordinary", "serial")


if __name__ == "__main__":
    unittest.main()
