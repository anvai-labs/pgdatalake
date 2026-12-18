"""Exercise the read-planning guard on the real tree and on small fixtures."""

from pathlib import Path
import tempfile
import unittest

import check_read_planning as guard


# A minimal face that goes through the model everywhere: sizing via the
# template, path costs from the model's value (assigned or received).
FDW = """\
/* priced by lakehouse_read_cost: 10 * pages + 10 * rows * cpu_operator_cost */
void
lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *rel, Oid id)
{
\tif (lakehouse_read_size(root, rel, &sizer, &id))
\t\treturn;
\telog(DEBUG1, "seq_page_cost is not ours");
}

void
lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *rel, Oid id)
{
\tLakehouseReadCost cost;
\tLakehousePartialShape shape;

\tcost = lakehouse_read_cost(rel->rows, rel->pages);
\tpath = create_foreignscan_path(root, rel, NULL, rel->rows, 0,
\t\t\t\t\t\t\t\t   cost.startup_cost, cost.total_cost,
\t\t\t\t\t\t\t\t   NIL, NULL, NULL, NIL, NIL);
\tif (lakehouse_read_partial_shape(rel, &shape))
\t\tlakehouse_read_cost_partial(&path->path, rel, cost, &shape);
}
"""
MANAGED = """\
void
lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel, RangeTblEntry *rte)
{
\t(void) lakehouse_read_size(root, rel, &managed_sizer, rte);
}

static void
lakehouse_managed_price_plain_reads(RelOptInfo *rel)
{
\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);

\tpath->startup_cost = cost.startup_cost;
\tpath->total_cost = cost.total_cost;
}

static void
lakehouse_managed_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel)
{
\tLakehouseReadCost cost;
\tLakehousePartialShape shape;

\tcost = lakehouse_read_cost(rel->rows, rel->pages);
\tif (lakehouse_read_partial_shape(rel, &shape))
\t\tlakehouse_read_cost_partial(&ppath->path, rel, cost, &shape);
\tcpath = make_path(root, rel, cost);
}

static CustomPath *
make_path(PlannerInfo *root, RelOptInfo *rel, LakehouseReadCost cost)
{
\tcpath->path.startup_cost = cost.startup_cost;
\tcpath->path.total_cost = cost.total_cost;
\treturn cpath;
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
        (self.lake / "fdw_plan.c").write_text(FDW)
        (self.lake / "managed_scan.c").write_text(MANAGED)
        (self.lake / guard.SHARED).write_text(SHARED)
        (self.lake / "lakehouse.h").write_text("/* cpu_tuple_cost is core's */\n")

    def edit(self, name, old, new):
        path = self.lake / name
        text = path.read_text()
        self.assertEqual(text.count(old), 1, old)
        path.write_text(text.replace(old, new))

    def problems(self):
        return guard.check(self.root)

    def test_real_tree_passes(self):
        root = Path(__file__).resolve().parents[1]
        self.assertEqual(guard.check(root), [])

    def test_fixture_passes_and_comments_may_name_the_model(self):
        self.assertEqual(self.problems(), [])

    def test_a_cost_parameter_in_a_face_fails(self):
        self.edit("managed_scan.c", "\tpath->total_cost = cost.total_cost;\n",
                  "\tpath->total_cost = cost.total_cost * seq_page_cost;\n")
        problems = self.problems()
        self.assertTrue(any("names seq_page_cost" in p for p in problems), problems)

    def test_parallel_cost_parameters_are_covered(self):
        for parameter in ("parallel_tuple_cost", "parallel_setup_cost", "cpu_index_tuple_cost"):
            (self.lake / "fdw_plan.c").write_text(FDW + f"static double x = {parameter};\n")
            self.assertTrue(any(f"names {parameter}" in p for p in self.problems()), parameter)

    def test_a_core_coster_fails(self):
        self.edit("managed_scan.c", "\tpath->startup_cost = cost.startup_cost;\n",
                  "\tcost_seqscan(path, root, rel, NULL);\n\tpath->startup_cost = cost.startup_cost;\n")
        problems = self.problems()
        self.assertTrue(any("calls cost_seqscan" in p for p in problems), problems)

    def test_a_formula_hidden_in_a_lakehouse_header_fails(self):
        (self.lake / "lakehouse.h").write_text(
            "#define OWN_COST(r) ((r)->pages * seq_page_cost)\n")
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: names seq_page_cost; a header must not carry a scan "
            "cost (use read_planning.c)"])

    def test_a_path_cost_not_from_the_model_fails(self):
        self.edit("managed_scan.c", "\tpath->total_cost = cost.total_cost;\n",
                  "\tpath->total_cost = rel->pages * 0.9;\n")
        problems = self.problems()
        self.assertTrue(any("sets total_cost from 'rel->pages * 0.9'" in p for p in problems),
                        problems)

    def test_foreign_path_costs_not_from_the_model_fail(self):
        self.edit("fdw_plan.c", "cost.startup_cost, cost.total_cost,", "0.0, total,")
        problems = self.problems()
        self.assertTrue(any("passes create_foreignscan_path costs ['0.0', 'total']" in p
                            for p in problems), problems)

    def test_an_unused_model_call_does_not_satisfy_the_rule(self):
        self.edit("managed_scan.c",
                  "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);\n",
                  "\tLakehouseReadCost unused = lakehouse_read_cost(rel->rows, rel->pages);\n"
                  "\tLakehouseReadCost cost;\n")
        problems = self.problems()
        self.assertTrue(any("lakehouse_managed_price_plain_reads sets a path cost without "
                            "taking cost from lakehouse_read_cost" in p for p in problems),
                        problems)

    def test_a_hand_built_cost_fails(self):
        for built in ("\tLakehouseReadCost cost = {0.0, 1.0};\n",
                      "\tcost = (LakehouseReadCost) {0.0, 1.0};\n",
                      "\tcost.total_cost = 1.0;\n"):
            (self.lake / "managed_scan.c").write_text(
                MANAGED.replace("\tcpath = make_path(root, rel, cost);\n",
                                built + "\tcpath = make_path(root, rel, cost);\n"))
            self.assertTrue(any("LakehouseReadCost by hand" in p
                                for p in self.problems()), built)

    def test_an_entry_point_that_stops_calling_the_model_fails(self):
        self.edit("fdw_plan.c", "\tif (lakehouse_read_size(root, rel, &sizer, &id))\n",
                  "\tif (own_size(root, rel, &id))\n")
        self.assertEqual(self.problems(), [
            "fdw_plan.c: lakehouse_GetForeignRelSize does not call lakehouse_read_size "
            "(read_planning.c)"])

    def test_a_call_elsewhere_does_not_satisfy_an_entry_point(self):
        self.edit("managed_scan.c",
                  "\t(void) lakehouse_read_size(root, rel, &managed_sizer, rte);\n",
                  "\t(void) own_size(root, rel, rte);\n")
        (self.lake / "managed_scan.c").write_text(
            (self.lake / "managed_scan.c").read_text()
            + "\nstatic void\nunused(void)\n{\n\t(void) lakehouse_read_size(0, 0, 0, 0);\n}\n")
        self.assertEqual(self.problems(), [
            "managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size "
            "(read_planning.c)"])

    def test_a_missing_entry_point_fails(self):
        (self.lake / "managed_scan.c").write_text(
            MANAGED.replace("lakehouse_managed_price_plain_reads", "renamed_pricing"))
        self.assertIn("managed_scan.c: entry point lakehouse_managed_price_plain_reads not found",
                      self.problems())

    def test_compound_writes_to_a_path_cost_fail(self):
        for write in ("\tpath->total_cost *= 0.9;\n", "\tpath->total_cost += 1;\n",
                      "\tpath->startup_cost /= 2;\n", "\tpath->total_cost++;\n",
                      "\t--path->total_cost;\n"):
            (self.lake / "managed_scan.c").write_text(MANAGED.replace(
                "\tpath->total_cost = cost.total_cost;\n",
                "\tpath->total_cost = cost.total_cost;\n" + write))
            self.assertTrue(any("lakehouse_managed_price_plain_reads changes" in p
                                for p in self.problems()), write)

    def test_a_compound_write_to_a_partial_foreign_path_fails(self):
        self.edit("fdw_plan.c", "\t\tlakehouse_read_cost_partial(&path->path, rel, cost, &shape);\n",
                  "\t\tlakehouse_read_cost_partial(&path->path, rel, cost, &shape);\n"
                  "\tpartial->path.total_cost *= 0.5;\n")
        problems = self.problems()
        self.assertTrue(any("lakehouse_GetForeignPaths changes total_cost with '*='" in p
                            for p in problems), problems)

    def test_changing_the_model_cost_after_the_call_fails(self):
        for change in ("\tcost = own_discount(cost);\n", "\tcost.total_cost *= 0.9;\n",
                       "\tcost.total_cost++;\n"):
            (self.lake / "managed_scan.c").write_text(MANAGED.replace(
                "\tcpath = make_path(root, rel, cost);\n",
                change + "\tcpath = make_path(root, rel, cost);\n"))
            problems = self.problems()
            self.assertTrue(any("assigns cost from something other than" in p
                                or "by hand" in p for p in problems), (change, problems))

    def test_a_wrapped_model_declaration_passes(self):
        # pgindent wraps a long declaration after the '='.
        self.edit("managed_scan.c",
                  "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);\n",
                  "\tLakehouseReadCost cost =\n\t\tlakehouse_read_cost(rel->rows, rel->pages);\n")
        self.assertEqual(self.problems(), [])

    def test_a_macro_assigning_a_path_cost_fails(self):
        macro = "#define PRICE(p) ((p)->total_cost = (p)->parent->pages * 0.9)\n"
        (self.lake / "managed_scan.c").write_text(macro + MANAGED)
        self.assertIn("managed_scan.c:1: a macro assigns a path cost; read costs come from "
                      "lakehouse_read_cost in read_planning.c", self.problems())
        (self.lake / "managed_scan.c").write_text(MANAGED)
        (self.lake / "lakehouse.h").write_text("#define PRICE(p) \\\n\t((p)->startup_cost += 1)\n")
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: a macro assigns a path cost; read costs come from "
            "lakehouse_read_cost in read_planning.c"])

    def test_pricing_in_another_lakehouse_source_fails_unless_registered(self):
        helper = ("static void\ndiscount(Path *path)\n{\n"
                  "\tpath->total_cost = path->rows * seq_page_cost;\n}\n")
        (self.lake / "helpers.c").write_text(helper)
        self.assertEqual(len(self.problems()), 1)
        self.assertIn("helpers.c:2: discount prices work outside the read model",
                      self.problems()[0])
        for body in ("\tcost_seqscan(path, root, rel, NULL);\n", "\tpath->total_cost *= 0.9;\n"):
            (self.lake / "helpers.c").write_text(
                "static void\ndiscount(Path *path)\n{\n" + body + "}\n")
            self.assertEqual(len(self.problems()), 1, body)

        registered = dict(guard.PRICES_OTHER_WORK)
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", registered))
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): "a test site"}
        self.assertEqual(self.problems(), [])

    def test_a_stale_registry_entry_fails(self):
        (self.lake / "helpers.c").write_text("static void\nidle(void)\n{\n}\n")
        registered = dict(guard.PRICES_OTHER_WORK)
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", registered))
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): "a test site"}
        self.assertEqual(self.problems(), [
            "helpers.c: discount is registered in PRICES_OTHER_WORK but prices nothing "
            "(or is gone); remove the entry"])

    def test_the_model_including_a_face_fails(self):
        (self.lake / guard.SHARED).write_text(SHARED + '#include "lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(),
                         ["read_planning.c: includes face header lakehouse_fdw.h"])


if __name__ == "__main__":
    unittest.main()
