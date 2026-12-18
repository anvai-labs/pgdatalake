"""Exercise the read-planning guard on the real tree and on small fixtures."""

from pathlib import Path
import tempfile
import unittest

import check_read_planning as guard


# A minimal face that goes through the model everywhere: sizing via the
# template, path costs from the model's value (assigned or received), the
# count path's registered flat cost.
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

\tcost = lakehouse_read_cost(baserel->rows, baserel->pages);
\tpath = create_foreignscan_path(root, baserel, NULL, baserel->rows, 0,
\t\t\t\t\t\t\t\t   cost.startup_cost, cost.total_cost,
\t\t\t\t\t\t\t\t   NIL, NULL, NULL, NIL, NIL);
\tif (lakehouse_read_partial_shape(baserel, &shape))
\t\tlakehouse_read_cost_partial(&path->path, baserel, cost, &shape);
\tupper = create_foreign_upper_path(root, output_rel, target, 1, 0, 0.0, 10.0,
\t\t\t\t\t\t\t\t NIL, NULL, NIL, NIL);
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
SHARED_C = '#include "postgres.h"\n#include "read_planning.h"\n'
SHARED_H = '#include "postgres.h"\n'
PLAIN_WRITE = "\tpath->total_cost = cost.total_cost;\n"
MODEL_CALL = "\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n"
SIZED = "\tif (lakehouse_read_size(root, rel, &sizer, &id))\n\t\treturn;\n"
CALL_SIZE = "\t\tlakehouse_read_size(root, rel, &sizer, &id);\n"
MADE = "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);\n"


class ReadPlanningGuardTest(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.root = Path(self.tempdir.name)
        self.lake = self.root / guard.LAKE
        self.lake.mkdir(parents=True)
        self.write("fdw_plan.c", FDW)
        self.write("managed_scan.c", MANAGED)
        self.write(guard.SHARED[0], SHARED_C)
        self.write(guard.SHARED[1], SHARED_H)
        self.write("lakehouse.h", "/* cpu_tuple_cost is core's */\n")
        # The real registry describes the real tree (test_real_tree_passes
        # holds it exact); a miniature tree starts with none.
        self.registry = guard.PRICES_OTHER_WORK
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", self.registry))
        guard.PRICES_OTHER_WORK = {}

    def write(self, name, text):
        (self.lake / name).write_text(text)

    def edit(self, name, old, new):
        path = self.lake / name
        text = path.read_text()
        self.assertEqual(text.count(old), 1, old)
        path.write_text(text.replace(old, new))

    def append(self, name, text):
        self.write(name, (self.lake / name).read_text() + text)

    def problems(self):
        return guard.check(self.root)

    def assert_flagged(self, *fragments):
        """Each fragment appears in some problem (problems may number more)."""
        problems = self.problems()
        for fragment in fragments:
            self.assertTrue(any(fragment in problem for problem in problems),
                            (fragment, problems))
        return problems

    def test_real_tree_passes(self):
        guard.PRICES_OTHER_WORK = self.registry
        self.assertEqual(guard.check(guard.REPO), [])

    def test_fixture_passes_and_comments_may_name_the_model(self):
        self.assertEqual(self.problems(), [])

    def test_the_costers_come_from_cores_cost_header(self):
        for coster in ("cost_seqscan", "cost_qual_eval", "initial_cost_hashjoin",
                       "final_cost_nestloop"):
            self.assertRegex(guard.CORE_COSTERS.pattern, coster)
        self.assertNotIn("cost_label", guard.CORE_COSTERS.pattern)

    def test_a_cost_parameter_in_a_face_fails(self):
        self.edit("managed_scan.c", PLAIN_WRITE, "\tpath->total_cost = cost.total_cost * seq_page_cost;\n")
        self.assert_flagged("managed_scan.c:13: names seq_page_cost")

    def test_every_cost_parameter_is_covered(self):
        for parameter in ("seq_page_cost", "random_page_cost", "cpu_tuple_cost", "cpu_index_tuple_cost",
                          "cpu_operator_cost", "parallel_tuple_cost", "parallel_setup_cost",
                          "recursive_worktable_factor", "disable_cost"):
            self.write("fdw_plan.c", FDW + f"static double x = {parameter};\n")
            self.assert_flagged(f"fdw_plan.c:25: names {parameter}")

    def test_a_core_coster_fails_and_a_lookalike_name_passes(self):
        self.edit("managed_scan.c", PLAIN_WRITE, "\tcost_seqscan(path, root, rel, NULL);\n" + PLAIN_WRITE)
        self.assert_flagged("managed_scan.c:13: calls cost_seqscan")
        self.write("managed_scan.c", MANAGED)
        self.edit("managed_scan.c", PLAIN_WRITE, "\tcost_label(1);\n" + PLAIN_WRITE)
        self.assertEqual(self.problems(), [])

    def test_core_path_builders_fail(self):
        for builder in ("create_seqscan_path", "create_tidscan_path", "create_customscan_path"):
            self.write("managed_scan.c", MANAGED.replace(
                PLAIN_WRITE, f"\tadd_path(rel, {builder}(root, rel, NULL));\n" + PLAIN_WRITE))
            self.assert_flagged(f"builds a path core prices ({builder})")

    def test_foreign_path_costs_not_from_the_model_fail(self):
        self.edit("fdw_plan.c", "cost.startup_cost, cost.total_cost,", "0.0, total,")
        self.assert_flagged("passes create_foreignscan_path costs ['0.0', 'total']")

    def test_the_count_path_flat_cost_is_the_registered_pair(self):
        for pair in ("0.0, 20.0", "0.0, rel->rows * 10.0", "cost.startup_cost, cost.total_cost"):
            self.write("fdw_plan.c", FDW.replace("1, 0, 0.0, 10.0,", "1, 0, " + pair + ","))
            self.assert_flagged("fdw_plan.c:22: the count path's flat cost is")
        self.write("fdw_plan.c", FDW.replace("1, 0, 0.0, 10.0,", "1, 0, 0.0, 10.0 /* total */,"))
        self.assertEqual(self.problems(), [])

    def test_writes_to_a_path_cost_other_than_the_model_fail(self):
        for write, fragment in (("\tpath->total_cost *= 0.9;\n", "changes total_cost with '*='"),
                                ("\tpath->startup_cost += 1;\n", "changes startup_cost with '+='"),
                                ("\tpath->total_cost /= 2;\n", "changes total_cost with '/='"),
                                ("\tpath->total_cost++;\n", "changes total_cost with '++'"),
                                ("\t--path->total_cost;\n", "changes total_cost with '--'"),
                                ("\tpath->total_cost = rel->pages * 0.9;\n",
                                 "sets total_cost from 'rel->pages * 0.9', not from the model's cost"),
                                ("\tpath.total_cost = 10.0;\n",
                                 "sets total_cost from '10.0', not from the model's cost"),
                                ("\tpath->startup_cost = cost.total_cost;\n",
                                 "sets startup_cost from 'cost.total_cost', not from the model's cost"),
                                ("\tpath->total_cost = cost.startup_cost;\n",
                                 "sets total_cost from 'cost.startup_cost', not from the model's cost")):
            self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE + write))
            self.assert_flagged(f"managed_scan.c:14: {fragment}")

    def test_a_value_of_the_model_type_is_made_only_by_the_model(self):
        for change in ("\tcost = own_discount(cost);\n",
                       "\tcost.total_cost *= 0.9;\n",
                       "\tcost.total_cost = cost.startup_cost;\n",
                       "\t++cost.total_cost;\n"):
            self.write("managed_scan.c", MANAGED.replace(
                "\tcpath = make_path(root, rel, cost);\n",
                change + "\tcpath = make_path(root, rel, cost);\n"))
            problems = self.problems()
            self.assertTrue(any("lakehouse_managed_set_rel_pathlist: writes cost" in problem
                                for problem in problems), (change, problems))
        for built in ("\tLakehouseReadCost cost = {0.0, 1.0};\n",
                      "\tLakehouseReadCost copy = {0.0, 1.0};\n",
                      "\tcost = (LakehouseReadCost) {0.0, 1.0};\n",
                      "\tLakehouseReadCost copy = other;\n"):
            self.write("managed_scan.c", MANAGED.replace(
                "\tcpath = make_path(root, rel, cost);\n",
                built + "\tcpath = make_path(root, rel, cost);\n"))
            self.assert_flagged("builds a LakehouseReadCost by hand")

    def test_the_model_prices_a_relations_own_rows_and_pages(self):
        for call in ("lakehouse_read_cost(rel->rows * 0.9, rel->pages)",
                     "lakehouse_read_cost(rel->rows, rel->pages / 2)",
                     "lakehouse_read_cost(rel->tuples, rel->pages)"):
            self.write("managed_scan.c", MANAGED.replace("lakehouse_read_cost(rel->rows, rel->pages)", call))
            first, second = call[call.index("(") + 1:-1].split(", ")
            self.assert_flagged(f"calls lakehouse_read_cost with ['{first}', '{second}'], "
                                f"not a relation's own x->rows and x->pages")
        self.write("managed_scan.c", MANAGED.replace("rel->rows", "relation->rows").replace("rel->pages", "relation->pages"))
        self.assertEqual(self.problems(), [])

    def test_a_wrapped_model_declaration_passes(self):
        # pgindent wraps a long declaration after the '='.
        self.edit("managed_scan.c", MADE, "\tLakehouseReadCost cost =\n\t\tlakehouse_read_cost(rel->rows, rel->pages);\n")
        self.assertEqual(self.problems(), [])

    def test_names_that_are_not_path_costs_or_model_values_pass(self):
        self.append("managed_scan.c", """
static int
budget(void)
{
\tint			cost = 3;

\treturn cost;
}

static double
spool(double rows)
{
\tdouble		startup_cost = 0;
\tdouble		total_cost = rows;

\ttotal_cost += rows;
\treturn startup_cost + total_cost;
}
""")
        self.assertEqual(self.problems(), [])

    def test_a_path_cost_needs_a_model_value_declared_in_its_function(self):
        # An unused model call elsewhere leaves the setter without a model value.
        self.edit("managed_scan.c", MADE,
                  "\tLakehouseReadCost unused = lakehouse_read_cost(rel->rows, rel->pages);\n"
                  "\tLakehouseReadCost value = unused;\n")
        self.assert_flagged("builds a LakehouseReadCost by hand")
        self.write("managed_scan.c", MANAGED.replace(MADE, "\tLakehouseReadCost value = {0, 1};\n"))
        self.assert_flagged("builds a LakehouseReadCost by hand",
                            "sets total_cost from 'cost.total_cost', but cost is no "
                            "LakehouseReadCost this function takes from the model")

    def test_an_entry_point_that_stops_calling_the_model_fails(self):
        self.edit("fdw_plan.c", "\tif (lakehouse_read_size(root, rel, &sizer, &id))\n",
                  "\tif (own_size(root, rel, &id))\n")
        self.assertEqual(self.problems(), [
            "fdw_plan.c: lakehouse_GetForeignRelSize does not call lakehouse_read_size "
            "(read_planning.c)"])

    def test_a_call_elsewhere_does_not_satisfy_an_entry_point(self):
        self.edit("managed_scan.c", "\t(void) lakehouse_read_size(root, rel, &managed_sizer, rte);\n",
                  "\t(void) own_size(root, rel, rte);\n")
        self.append("managed_scan.c", "\nstatic void\nunused(void)\n{\n\t(void) lakehouse_read_size(0, 0, 0, 0);\n}\n")
        self.assertEqual(self.problems(), [
            "managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size "
            "(read_planning.c)"])

    def test_dead_code_satisfies_nothing_and_breaks_nothing(self):
        dead = ("\t#if 0\n\tlakehouse_read_size(root, rel, &sizer, &id);\n#endif\n"
                "\tif (0)\n\t{\n\t\tlakehouse_read_size(root, rel, &sizer, &id);\n\t}\n\treturn;\n")
        self.write("fdw_plan.c", FDW.replace("\tif (lakehouse_read_size(root, rel, &sizer, &id))\n\t\treturn;\n", dead))
        self.assertEqual(self.problems(), [
            "fdw_plan.c: lakehouse_GetForeignRelSize does not call lakehouse_read_size "
            "(read_planning.c)"])
        self.write("fdw_plan.c", FDW)
        # A discounted call that is compiled out is not a cost; the #else branch is live.
        branches = ("#if 0\n\tcost = lakehouse_read_cost(rel->rows * 0.9, rel->pages);\n"
                    "#else\n\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n#endif\n")
        self.write("managed_scan.c", MANAGED.replace(MODEL_CALL, branches))
        self.assertEqual(self.problems(), [])
        self.write("managed_scan.c", MANAGED.replace(MODEL_CALL, branches.replace(
            "rel->rows * 0.9, rel->pages);\n#else", "rel->rows, rel->pages);\n#else").replace(
            "#else\n\tcost = lakehouse_read_cost(rel->rows, rel->pages);", "#else\n\tcost = lakehouse_read_cost(rel->rows * 0.9, rel->pages);")))
        self.assert_flagged("calls lakehouse_read_cost with ['rel->rows * 0.9', 'rel->pages']")

    def test_dead_bodies_of_every_shape_satisfy_no_entry_point(self):
        dead = [
            "\twhile (0)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\twhile (false)\n" + CALL_SIZE,
            "\tfor (; 0;)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tfor (i = 0; 1 == 1 && 0; i++)\n" + CALL_SIZE,
            "\tif (0)\n" + CALL_SIZE,
            "\tif (0 == 1)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (!1)\n" + CALL_SIZE,
            "\tif (false)\n\t\t{\n" + CALL_SIZE + "\t\t}\n\telse\n\t\treturn;\n",
            "#if 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 0 == 1\n" + CALL_SIZE + "#endif\n",
            "#if 0\n" + CALL_SIZE + "#else\n\treturn;\n#endif\n",
            "#if 1\n\treturn;\n#elif 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 0\n\t;\n#elif 0\n" + CALL_SIZE + "#endif\n",
            "#if 0\n\t;\n#elif 1 == 2\n" + CALL_SIZE + "#else\n\treturn;\n#endif\n",
            "#if 0\n\t;\n#elif 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 0\n\t;\n#elif 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 1\n\treturn;\n#elif 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 1 \\\n\t&& 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 0 \\\n\t&& 1\n" + CALL_SIZE + "#endif\n",
            "\tif (x)\n\t{\n\t\t;\n\t}\n\twhile (0)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (1)\n\t{\n\t\treturn;\n\t}\n\telse\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (0 == 0)\n\t\treturn;\n\telse\n" + CALL_SIZE,
            "\tif (1)\n\t\treturn;\n\telse if (x)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (1)\n\t\treturn;\n\telse\n\t\tif (x)\n\t\t\treturn;\n\t\telse\n" + CALL_SIZE,
        ]
        for body in dead:
            self.write("fdw_plan.c", FDW.replace(SIZED, body))
            self.assertEqual(self.problems(), [
                "fdw_plan.c: lakehouse_GetForeignRelSize does not call lakehouse_read_size "
                "(read_planning.c)"], body)

    def test_what_is_not_known_to_be_dead_still_counts(self):
        live = [
            "\twhile (x)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tfor (;;)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (0 && x)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (sizeof(int) == 0)\n" + CALL_SIZE,
            "\tdo {\n" + CALL_SIZE + "\t} while (0);\n",
            "#ifdef X\n" + CALL_SIZE + "#endif\n",
            "#ifdef X\n#else\n" + CALL_SIZE + "#endif\n",
            "#if X\n#elif Y\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 1\n" + CALL_SIZE + "#endif\n",
            "#if 0\n\t;\n#elif X\n" + CALL_SIZE + "#endif\n",
            "#if 0\n\t;\n#elif 0\n\t;\n#else\n" + CALL_SIZE + "#endif\n",
            "\tif (x) { }\n\tdo {\n" + CALL_SIZE + "\t} while (0);\n",
            "\tif (1 / 2 == 0)\n" + CALL_SIZE,
            "\tif (1000 / 1024 == 0)\n\t{\n" + CALL_SIZE + "\t}\n",
            "\tif (0)\n\t\treturn;\n\telse\n" + CALL_SIZE,
            "\tif (1)\n\t\tif (x)\n\t\t\treturn;\n\t\telse\n" + CALL_SIZE,
            "\tif (1) do { return; } while (0); else\n" + CALL_SIZE,
            "\tswitch (0)\n\t{\n\tcase 1:\n" + CALL_SIZE + "\t}\n",
            "\tif (x ? 1 : 0)\n" + CALL_SIZE,
            "\tif (0 ? 1 : x)\n" + CALL_SIZE,
            "\twhile (x ? 0 : 1)\n" + CALL_SIZE,
            "#if X \\\n\t&& 1\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 1 \\\n\t&& 0\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
            "#if 0 \\\n\t|| x\n\treturn;\n#else\n" + CALL_SIZE + "#endif\n",
        ]
        for body in live:
            self.write("fdw_plan.c", FDW.replace(SIZED, body))
            self.assertEqual(self.problems(), [], body)

    def kept_statements(code):
        return guard.kept_statements(code)

    def test_blanked_statements_take_nothing_live_with_them(self):
        # (what it checks, the code, the calls that must remain)
        for code, want in (
                # chain after a constant-true if
                ("void\nf(void)\n{\n\tif (1) { a(); } else if (x) { b(); } else { c(); }\n\td();\n}\n", ["a()", "d()"]),
                # chain, then a false if with a live else
                ("void\nf(int x)\n{\n\tif (1) { p(); } else if (x) { q(); } else { r(); }\n\tif (0) s(); else t();\n}\n", ["p()", "t()"]),
                # else of a true if with a braceless body
                ("void\nf(void)\n{\n\tif (1) a(); else if (x) b(); else c();\n\td();\n}\n", ["a()", "d()"]),
                # else of a true if, simple
                ("void\nf(void)\n{\n\tif (1) { a(); } else b();\n\tc();\n}\n", ["a()", "c()"]),
                # a dead braceless body that is a braced if-else
                ("void\nf(void)\n{\n\tif (0) if (x) { a(); } else { b(); }\n\tc();\n}\n", ["c()"]),
                # a dead loop body that is a braced if-else
                ("void\nf(void)\n{\n\twhile (0) if (x) { a(); } else { b(); }\n\tc();\n}\n", ["c()"]),
                # dangling else stays live
                ("void\nf(int x)\n{\n\tif (1) if (x) a(); else b();\n\tc();\n}\n", ["a()", "b()", "c()"]),
                # else-if whose inner if is true
                ("void\nf(void)\n{\n\tif (1) { a(); } else if (1) b(); else c();\n\td();\n}\n", ["a()", "d()"]),
                # a false if with a chain: its else is live
                ("void\nf(void)\n{\n\tif (0) { a(); } else if (1) b(); else c();\n\td();\n}\n", ["b()", "d()"]),
                # a false if with a chain: all live but the first body
                ("void\nf(void)\n{\n\tif (0) { a(); } else if (x) b(); else c();\n\td();\n}\n", ["b()", "c()", "d()"]),
                # do loop left alone
                ("void\nf(void)\n{\n\tdo { a(); } while (x);\n\tb();\n}\n", ["a()", "b()"]),
                # a do body after a true if: its else is left live
                ("void\nf(void)\n{\n\tif (1) do { a(); } while (0); else b();\n\tc();\n}\n", ["a()", "b()", "c()"]),
                # empty statement bodies
                ("void\nf(void)\n{\n\tif (1) ; else b();\n\tc();\n\tif (0) ; else e();\n}\n", ["c()", "e()"]),
                # while (0) after a closed block is a loop, not a do tail
                ("void\nf(void)\n{\n\tif (x) { a(); }\n\twhile (0) { b(); }\n\tc();\n}\n", ["a()", "c()"]),
                # a do tail after a closed block stays
                ("void\nf(void)\n{\n\tif (x) { a(); } do { b(); } while (0);\n\tc();\n}\n", ["a()", "b()", "c()"]),
                # a braceless do
                ("void\nf(void)\n{\n\tdo a(); while (0);\n\tb();\n}\n", ["a()", "b()"]),
                # C integer division is not float division
                ("void\nf(void)\n{\n\tif (1 / 2 == 0) a(); else b();\n\tif (1000 / 1024 == 0) c();\n}\n", ["a()", "c()"]),
                # the conditional operator
                ("void\nf(void)\n{\n\tif (0 ? 1 : 0) a();\n\tif (1 ? 0 : 1) b();\n\tc();\n}\n", ["c()"]),
                # C octal and suffixes
                ("void\nf(void)\n{\n\tif (010 == 8) a(); else b();\n\tif (0x0) c();\n}\n", ["a()"]),
                # what stays live: names, sizeof, switch
                ("void\nf(int x)\n{\n\tif (0 && x) a();\n\tif (sizeof(int) == 0) b();\n\tswitch (0) { case 1: c(); }\n\tif (x) d(); else e();\n}\n", ["a()", "b()", "c()", "d()", "e()"]),
        ):
            self.assertEqual(guard.kept_statements(code), want, code)

    def test_the_condition_reader_uses_c_integer_semantics(self):
        for condition, value in (
                ("0", False), ("false", False), ("!1", False), ("1 == 1 && 0", False), ("0 || 0", False),
                ("0 ? 1 : 0", False), ("1 ? 0 : 1", False), ("0 ? 1 : 0 ? 1 : 0", False), ("0x0", False),
                ("010 == 8", True), ("0b101 == 5", True), ("0x1FUL == 31", True), ("1ULL == 1", True),
                ("1", True), ("true", True), ("!!5", True), ("1 && 2", True), ("0 || 1", True),
                ("1 ? 1 : 0", True), ("1 ? 1 : 0 ? 0 : 1", True), ("2 * 3 == 6 && 1", True),
                # integer division truncates toward zero, as in C
                ("1 / 2 == 0", True), ("1000 / 1024 == 0", True), ("-7 / 2 == -3", True), ("7 % -2 == 1", True),
                ("-7 % 2 == -1", True), ("10 / 3 / 2 == 1", True),
                # comparisons associate left and do not chain
                ("0 < 1 < 0", False), ("0 < 1 < 2", True), ("6 & 3 == 2", False),
                # C stops at a short circuit
                ("0 && 1 / 0", False), ("1 || 1 / 0", True),
                # unknown: a name, another construct, or undefined in C
                ("x", None), ("0 && x", None), ("sizeof(int) == 0", None), ("defined(X)", None),
                ("1 / 0", None), ("1 << 64", None), ("9223372036854775807 + 1 > 0", None),
                ("9223372036854775808 > 0", None), ("0, 0", None), ("0LUL", None), ("08", None),
                ("", None), ("()", None), ("0 0", None), ("1 --", None)):
            self.assertEqual(guard.constant(condition), value, condition)

    def test_an_alias_of_a_path_type_is_a_path_type(self):
        for typedefs, pointer in (
                ("typedef Path LakehouseNote;\n", "LakehouseNote *path"),
                ("typedef CustomPath *LakehouseHandle;\n", "LakehouseHandle path"),
                ("typedef Path LakehouseAlias;\ntypedef LakehouseAlias LakehouseNote;\n",
                 "LakehouseNote *path")):
            self.write("managed_scan.c", MANAGED + "\n" + typedefs + """
static void
annotate(""" + pointer + """)
{
\tpath->total_cost = 1;
}
""")
            problems = self.problems()
            self.assertTrue(problems and all("sets total_cost from '1'" in p for p in problems),
                            (typedefs, problems))
        # An alias of something else is not a path.
        self.write("managed_scan.c", MANAGED + """
typedef struct
{
\tdouble\t\ttotal_cost;
} LakehouseCost;
typedef LakehouseCost LakehouseNote;

static void
annotate(LakehouseNote *note)
{
\tnote.total_cost = 3;
}
""")
        self.assertEqual(self.problems(), [])

    def test_a_bookkeeping_member_named_like_a_cost_is_not_a_path(self):
        self.append("managed_scan.c", """
typedef struct
{
\tdouble\t\ttotal_cost;
\tint\t\t\tnote;
} LakehouseNote;

static void
annotate(LakehouseManagedScanState *state, RelOptInfo *rel)
{
\tLakehouseNote\tnote;
\tLakehouseNote\t*held = &note;

\tnote.total_cost = 3;
\tstate->notes.total_cost += 1;
\trel->notes.total_cost++;
}
""")
        self.assertEqual(self.problems(), [])

    def test_a_cost_written_into_any_path_or_plan_is_a_path_cost(self):
        target = "\tcpath = make_path(root, rel, cost);\n"
        prelude = ("\tCustomPath *cpath = makeNode(CustomPath);\n"
                   "\tCustomScan *cscan = makeNode(CustomScan);\n"
                   "\tRelOptInfo *rel = root->simple_rel_array[1];\n"
                   "\tPlan *plan = &cscan->scan.plan;\n"
                   "\tScan *scan = &cscan->scan;\n")
        line = MANAGED[:MANAGED.index(target)].count("\n") + prelude.count("\n") + 1
        for write, fragment in (
                ("\tcpath->path.total_cost *= 0.9;\n", "changes total_cost with '*='"),
                ("\t((Path *) lfirst(lc))->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tget_path(rel)->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\trel->cheapest_total_path->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tcscan->scan.plan.total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tcscan->scan.total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tplan->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tscan->startup_cost = 1;\n", "sets startup_cost from '1'")):
            self.write("managed_scan.c", MANAGED.replace(target, prelude + write + target))
            self.assert_flagged(f"managed_scan.c:{line}: {fragment}")

    def test_pointer_aliasing_passes_and_pins_the_declared_limit(self):
        # The docstring says text cannot see through a pointer to a cost. This
        # is that limit, pinned so that a tightening of the guard is a choice.
        self.edit("managed_scan.c", PLAIN_WRITE,
                  "\t\tdouble *alias = &path->total_cost;\n\n" + PLAIN_WRITE +
                  "\t\t*alias = cost.total_cost * 0.5;\n")
        self.assertEqual(self.problems(), [])

    def test_a_missing_face_or_module_is_reported(self):
        (self.lake / "fdw_plan.c").unlink()
        self.assertIn("fdw_plan.c: face planning file missing", self.problems())
        self.write("fdw_plan.c", FDW)
        (self.lake / guard.SHARED[0]).unlink()
        (self.lake / guard.SHARED[1]).unlink()
        self.assertEqual(self.problems(), [
            "read_planning.c: shared read-planning module missing",
            "read_planning.h: shared read-planning module missing"])

    def test_a_function_with_its_brace_on_the_signature_line_is_checked(self):
        self.append("managed_scan.c", "\nstatic void shave(Path *p) { p->total_cost *= 0.9; }\n")
        self.assert_flagged("managed_scan.c:36: changes total_cost with '*='")

    def test_a_function_with_its_brace_on_the_signature_line_is_found(self):
        # Its model values are recognised, and it can be an entry point.
        self.append("managed_scan.c", "\nstatic void set_costs(Path *p, LakehouseReadCost cost) "
                                     "{ p->startup_cost = cost.startup_cost; p->total_cost = cost.total_cost; }\n")
        self.assertEqual(self.problems(), [])
        one_line = ("static void\nlakehouse_managed_price_plain_reads(RelOptInfo *rel) "
                    "{ LakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages); "
                    "path->startup_cost = cost.startup_cost; path->total_cost = cost.total_cost; }\n")
        start = MANAGED.index("static void\nlakehouse_managed_price_plain_reads")
        end = MANAGED.index("static void\nlakehouse_managed_set_rel_pathlist")
        self.write("managed_scan.c", MANAGED[:start] + one_line + "\n" + MANAGED[end:])
        self.assertEqual(self.problems(), [])

    def test_a_header_may_not_name_a_cost_setting_or_call_a_coster(self):
        self.write("lakehouse.h", "#define OWN_COST(r) ((r)->pages * seq_page_cost)\n")
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: names seq_page_cost; a header must not carry a scan cost "
            "(use read_planning.c)"])
        self.write("lakehouse.h", "/* a comment may say cost_sort */\n")
        self.assertEqual(self.problems(), [])
        self.write("lakehouse.h", "static Cost sort_it(void);\nstatic Cost sort_it(void) { return cost_sort(NULL, NIL, false, 0, 0, 0, 0, 0.0, 0.0); }\n")
        self.assert_flagged("lakehouse.h:2: calls cost_sort; a header must not carry a scan cost")

    def test_a_missing_entry_point_fails(self):
        self.write("managed_scan.c", MANAGED.replace("lakehouse_managed_price_plain_reads", "renamed_pricing"))
        self.assertIn("managed_scan.c: entry point lakehouse_managed_price_plain_reads not found",
                      self.problems())

    def test_macros_cannot_carry_or_hide_a_cost(self):
        for macro, fragment in (("#define PRICE(p) ((p)->total_cost = (p)->parent->pages * 0.9)\n", "a macro assigns a path cost"),
                                ("#define TC total_cost\n", "a macro aliases a cost name"),
                                ("#define TC ((cost))\n", "a macro aliases a cost name"),
                                ("#define CAT(a, b) a##b\n", "a macro pastes tokens"),
                                ("#define SETC(p, n) ((p)->n *= 0.9)\n", "a macro that takes parameters contains a compound assignment"),
                                ("#define BUMP(p) ((p)->total_cost++)\n", "a macro assigns a path cost")):
            self.write("managed_scan.c", macro + MANAGED)
            self.assert_flagged(f"managed_scan.c:1: {fragment}")
        self.write("managed_scan.c", "#define TWICE(x) ((x) * 2)\n" + MANAGED)
        self.assertEqual(self.problems(), [])

    def test_a_macro_in_a_header_cannot_carry_a_cost(self):
        self.write("lakehouse.h", "#define PRICE(p) \\\n\t((p)->startup_cost += 1)\n")
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: a macro assigns a path cost; read costs come from lakehouse_read_cost "
            "in read_planning.c",
            "lakehouse.h:1: a macro that takes parameters contains a compound assignment or "
            "an increment"])
        self.write("lakehouse.h", "#define TC startup_cost\n")
        self.assert_flagged("lakehouse.h:1: a macro aliases a cost name")

    def test_pricing_in_another_lakehouse_source_needs_a_registry_entry(self):
        helper = ("static void\ndiscount(Path *path)\n{\n"
                  "\tpath->total_cost = path->rows * seq_page_cost;\n}\n")
        self.write("helpers.c", helper)
        problems = self.problems()
        self.assertEqual(len(problems), 2, problems)
        self.assert_flagged("helpers.c:4: discount prices work outside the read model (names seq_page_cost)",
                            "helpers.c:4: discount prices work outside the read model (writes path cost write)")
        for body in ("\tcost_seqscan(path, root, rel, NULL);\n", "\tpath->total_cost *= 0.9;\n",
                     "\tadd_path(rel, create_seqscan_path(root, rel, NULL));\n"):
            self.write("helpers.c", "static void\ndiscount(Path *path)\n{\n" + body + "}\n")
            self.assertEqual(len(self.problems()), 1, body)
        # Not pricing: a local that merely shares a cost name, or the model.
        self.write("helpers.c", "static double\nspool(double rows)\n{\n\tdouble\t\ttotal_cost = rows;\n\n"
                  "\ttotal_cost += rows;\n\treturn total_cost;\n}\n\n"
                  "static Cost\nread(void)\n{\n\treturn lakehouse_read_cost(1, 1).total_cost;\n}\n")
        self.assertEqual(self.problems(), [])

    def test_a_registry_entry_allows_exactly_its_tokens(self):
        registered = dict(guard.PRICES_OTHER_WORK)
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", registered))
        self.write("helpers.c", "static void\ndiscount(Path *path)\n{\n"
                  "\tpath->total_cost = path->rows * seq_page_cost;\n}\n")
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("seq_page_cost", "path cost write"))}
        self.assertEqual(self.problems(), [])
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("path cost write",))}
        self.assertEqual(self.problems(), [
            "helpers.c:4: discount may not use seq_page_cost (PRICES_OTHER_WORK allows ['path cost write'])"])
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("seq_page_cost", "cpu_tuple_cost", "path cost write"))}
        self.assertEqual(self.problems(), [
            "helpers.c: discount no longer uses cpu_tuple_cost; remove it from PRICES_OTHER_WORK"])

    def test_pricing_at_file_scope_in_another_source_fails(self):
        self.write("helpers.c", "static double *knob = &cpu_operator_cost;\n")
        self.assertEqual(self.problems(), [
            "helpers.c:1: names cpu_operator_cost at file scope; a read's cost comes from lakehouse_read_cost"])
        self.write("helpers.c", "#define PRICE(p) ((p)->total_cost = 3)\n")
        self.assert_flagged("helpers.c:1: a macro assigns a path cost")

    def test_a_stale_registry_entry_fails(self):
        self.write("helpers.c", "static void\nidle(void)\n{\n}\n")
        registered = dict(guard.PRICES_OTHER_WORK)
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", registered))
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("seq_page_cost",))}
        self.assertEqual(self.problems(), [
            "helpers.c: discount is registered in PRICES_OTHER_WORK but prices nothing (or is gone); "
            "remove the entry"])

    def test_the_model_including_a_face_fails_from_either_of_its_files(self):
        for name in guard.SHARED:
            for form in ('#include "lakehouse_fdw.h"', "#include <lakehouse_tableam.h>"):
                self.write(guard.SHARED[0], SHARED_C)
                self.write(guard.SHARED[1], SHARED_H)
                header = "lakehouse_fdw.h" if '"' in form else "lakehouse_tableam.h"
                self.write(name, (SHARED_C if name.endswith(".c") else SHARED_H) + form + "\n")
                self.assertEqual(self.problems(), [f"{name}: includes face header {header}"], form)


if __name__ == "__main__":
    unittest.main()
