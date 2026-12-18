"""Exercise the read-planning guard on the real tree and on small fixtures."""

from pathlib import Path
import tempfile
import unittest

import check_read_planning as guard


FACE = """\
/* lakehouse_read_cost prices it: 10 * pages + 10 * rows * cpu_operator_cost */
static void plan(void)
{
\t(void) lakehouse_read_size(root, rel, &sizer, arg);
\tcost = lakehouse_read_cost(rel->rows, rel->pages);
\telog(DEBUG1, "seq_page_cost is not ours");
}
"""
SHARED = '#include "postgres.h"\n#include "read_planning.h"\n'


class ReadPlanningGuardTest(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.lake = self.root / guard.LAKE
        self.lake.mkdir(parents=True)
        for name in guard.FACES:
            (self.lake / name).write_text(FACE)
        (self.lake / guard.SHARED).write_text(SHARED)

    def test_real_tree_passes(self):
        root = Path(__file__).resolve().parents[1]
        self.assertEqual(guard.check(root), [])

    def test_comments_and_strings_may_name_the_model(self):
        self.assertEqual(guard.check(self.root), [])

    def test_a_face_formula_fails(self):
        (self.lake / "managed_scan.c").write_text(
            FACE + "static Cost own(void) { return rel->pages * seq_page_cost * 0.9; }\n")
        problems = guard.check(self.root)
        self.assertEqual(len(problems), 1)
        self.assertIn("managed_scan.c:8: names seq_page_cost", problems[0])

    def test_a_face_that_stops_calling_the_model_fails(self):
        (self.lake / "fdw_plan.c").write_text(
            FACE.replace("lakehouse_read_cost(", "own_cost("))
        self.assertEqual(guard.check(self.root),
                         ["fdw_plan.c: does not call lakehouse_read_cost (read_planning.c)"])

    def test_a_face_that_stops_sizing_through_the_template_fails(self):
        (self.lake / "managed_scan.c").write_text(
            FACE.replace("lakehouse_read_size(", "own_size("))
        self.assertEqual(guard.check(self.root),
                         ["managed_scan.c: does not call lakehouse_read_size (read_planning.c)"])

    def test_the_model_including_a_face_fails(self):
        (self.lake / guard.SHARED).write_text(SHARED + '#include "lakehouse_fdw.h"\n')
        self.assertEqual(guard.check(self.root),
                         ["read_planning.c: includes face header lakehouse_fdw.h"])


if __name__ == "__main__":
    unittest.main()
