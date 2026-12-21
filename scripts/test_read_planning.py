"""Exercise the read-planning guard on the real tree and on small fixtures."""

import contextlib
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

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
lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *baserel, Oid id)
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
        for header in guard.FACE_HEADERS:
            self.write(header, "/* face header */\n")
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
            self.assertRegex(guard.CORE_COST_NAMES.pattern, coster)
        self.assertNotIn("cost_label", guard.CORE_COST_NAMES.pattern)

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
        for builder in ("create_seqscan_path", "create_tidscan_path", "create_projection_path"):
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

    def test_selecting_a_model_member_does_not_assign_its_cost_value(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for initializer in (True, False):
                for callee in ('lakehouse_read_cost', '(lakehouse_read_cost)'):
                    with self.subTest(face=face, initializer=initializer, callee=callee):
                        head = '\nvoid\nprobe(RelOptInfo *rel, LakehouseReadCost received)\n{\n'
                        lhs = ' LakehouseReadCost price' if initializer else ' LakehouseReadCost price;\n price'
                        call = f'{callee}(rel->rows, rel->pages)'
                        self.write(face, source + head + lhs + f' = {call};\n}}\n')
                        self.assertEqual(self.problems(), [])
                        self.write(face, source + head + lhs + f' = {call}.total_cost ? received : received;\n}}\n')
                        problems = self.problems()
                        self.write(face, source)
                        self.assertTrue(any("probe: writes price ('price =')" in p for p in problems), problems)
                        self.assertEqual(any('builds a LakehouseReadCost by hand' in p for p in problems), initializer)

    def test_conditional_member_selector_does_not_reclassify_model_value(self):
        self.append('managed_scan.c', '\nvoid\nprobe(RelOptInfo *rel, LakehouseReadCost received)\n{\n'
                    ' LakehouseReadCost price = lakehouse_read_cost(rel->rows, rel->pages)\n'
                    '#if 0\n .total_cost ? received : received\n#endif\n;\n}\n')
        self.assertEqual(self.problems(), [])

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

    def test_member_callback_named_like_the_model_is_not_a_model_call(self):
        helper = ('\nstruct Hooks { int (*lakehouse_read_cost)(int); };\nvoid\n'
                  'probe(struct Hooks hooks, struct Hooks *ref)\n{\n %s\n}\n')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for call in ('hooks.lakehouse_read_cost(1);', 'hooks. lakehouse_read_cost(1);',
                         'ref->\n lakehouse_read_cost(1);'):
                with self.subTest(face=face, call=call):
                    self.write(face, source + helper % call)
                    problems = self.problems()
                    self.write(face, source)
                    self.assertEqual(problems, [])

    def test_only_a_proven_member_selector_can_exclude_model_argument_checks(self):
        helper = ('\nstruct Hooks { LakehouseReadCost (*lakehouse_read_cost)(double, double); };\n'
                  'void\nprobe(RelOptInfo *rel, struct Hooks hooks, int n)\n{\n %s\n}\n')
        call = 'lakehouse_read_cost(rel->rows + 1, rel->pages)'
        for expr in (f'(void) {call};', f'(void) (n-->{call}.total_cost);',
                     f'(void)\n#if MEMBER\n hooks.\n#endif\n {call};',
                     f'#define UNUSED_SELECTOR ->\n (void) {call};'):
            with self.subTest(expr=expr):
                self.write('managed_scan.c', MANAGED + helper % expr)
                self.assert_flagged('not a relation\'s own x->rows and x->pages')

    def test_the_model_prices_a_relations_own_rows_and_pages(self):
        for call in ("lakehouse_read_cost(rel->rows * 0.9, rel->pages)",
                     "lakehouse_read_cost(rel->rows, rel->pages / 2)",
                     "lakehouse_read_cost(rel->tuples, rel->pages)"):
            self.write("managed_scan.c", MANAGED.replace("lakehouse_read_cost(rel->rows, rel->pages)", call))
            first, second = call[call.index("(") + 1:-1].split(", ")
            self.assert_flagged(f"calls lakehouse_read_cost with ['{first}', '{second}'], "
                                f"not a relation's own x->rows and x->pages")
        self.write("managed_scan.c", MANAGED.replace("RelOptInfo *rel", "RelOptInfo *relation")
                   .replace("rel->rows", "relation->rows").replace("rel->pages", "relation->pages"))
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

    def test_dead_text_is_read_as_live(self):
        # The guard reads text, not control flow: these limits are declared,
        # and pinned so that a change to them is a choice.
        for body in ("#if 0\n" + CALL_SIZE + "#endif\n\treturn;\n",
                     "\tif (0)\n" + CALL_SIZE,
                     "\tif (-1 > 0u)\n\t{\n" + CALL_SIZE + "\t}\n",
                     "\treturn;\n" + CALL_SIZE,
                     "\t(void) sizeof(lakehouse_read_size(root, rel, &sizer, &id));\n",
                     "\t(void) (0 ? lakehouse_read_size(root, rel, &sizer, &id) : 0);\n"):
            self.write("fdw_plan.c", FDW.replace(SIZED, body))
            self.assertEqual(self.problems(), [], body)
        # Pricing is refused wherever it sits, compiled or not.
        for dead in ("#if 0\n\tpath->total_cost *= 0.9;\n#endif\n",
                     "\tif (0)\n\t\tpath->total_cost *= 0.9;\n",
                     "\tif (-1 < 0u)\n\t\tpath->total_cost *= 0.9;\n"):
            self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE + dead))
            self.assert_flagged("changes total_cost with '*='")
        self.write("managed_scan.c", MANAGED.replace(
            MODEL_CALL, "#if 0\n\tcost = lakehouse_read_cost(rel->rows * 0.9, rel->pages);\n#endif\n" + MODEL_CALL))
        self.assert_flagged("calls lakehouse_read_cost with ['rel->rows * 0.9', 'rel->pages']")

    def test_every_member_named_like_a_cost_is_a_path_cost(self):
        # No member of these names is exempt, whatever holds it: a face names
        # its own bookkeeping members otherwise.
        target = "\tcpath = make_path(root, rel, cost);\n"
        line = MANAGED[:MANAGED.index(target)].count("\n") + 1
        for write, fragment in (
                ("\tcpath->path.total_cost *= 0.9;\n", "changes total_cost with '*='"),
                ("\t((Path *) lfirst(lc))->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tget_path(rel)->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\trel->cheapest_total_path->total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tcscan->scan.plan.total_cost = 1;\n", "sets total_cost from '1'"),
                ("\tscan->startup_cost = 1;\n", "sets startup_cost from '1'"),
                # bookkeeping, whatever its type or member is called
                ("\tnote.total_cost = 3;\n", "sets total_cost from '3'"),
                ("\tstate->notes.total_cost += 1;\n", "changes total_cost with '+='"),
                ("\trel->notes.total_cost++;\n", "changes total_cost with '++'"),
                ("\th->planned.total_cost = 1.0;\n", "sets total_cost from '1.0'"),
                ("\tb->total_cost = 1.0;\n", "sets total_cost from '1.0'")):
            self.write("managed_scan.c", MANAGED.replace(target, write + target))
            self.assert_flagged(f"managed_scan.c:{line}: {fragment}")
        # An alias, of any declarator form, changes nothing.
        self.append("managed_scan.c", "\ntypedef Path LakehouseNote, *LakehouseNotePtr;\n\n"
                    "static void\nprobe(LakehouseNotePtr p)\n{\n\tp->total_cost = 1.0;\n}\n")
        self.assert_flagged("sets total_cost from '1.0', not from the model's cost")

    def test_each_model_value_is_declared_on_its_own(self):
        self.edit("managed_scan.c", MADE,
                  "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages), other;\n")
        self.assert_flagged("managed_scan.c:10: declares more than one LakehouseReadCost")
        # Parameters of a definition or a prototype are not declarations, and
        # a comma inside the model's call is not a second variable.
        self.write("managed_scan.c", "static CustomPath *make_path(PlannerInfo *root,\n"
                   "\t\t\t\t\t\t\t LakehouseReadCost cost,\n\t\t\t\t\t\t\t RelOptInfo *rel);\n" + MANAGED)
        self.assertEqual(self.problems(), [])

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
            "lakehouse.h:1: a macro names a core cost setting (seq_page_cost); read costs come "
            "from lakehouse_read_cost in read_planning.c"])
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
        # The refused token sits on its own line, so the report names its line.
        self.write("helpers.c", "static void\ndiscount(Path *path)\n{\n"
                  "\tpath->total_cost = path->rows;\n\tpath->rows *= seq_page_cost;\n}\n")
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("seq_page_cost", "path cost write"))}
        self.assertEqual(self.problems(), [])
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("path cost write",))}
        self.assertEqual(self.problems(), [
            "helpers.c:5: discount may not use seq_page_cost (PRICES_OTHER_WORK allows ['path cost write'])"])
        guard.PRICES_OTHER_WORK = {("helpers.c", "discount"): ("a test site", ("seq_page_cost", "cpu_tuple_cost", "path cost write"))}
        self.assertEqual(self.problems(), [
            "helpers.c: discount no longer uses cpu_tuple_cost; remove it from PRICES_OTHER_WORK"])

    def test_pricing_at_file_scope_in_another_source_fails(self):
        self.write("helpers.c", "static double *knob = &cpu_operator_cost;\n")
        self.assertEqual(self.problems(), [
            "helpers.c:1: names cpu_operator_cost at file scope; a read's cost comes from lakehouse_read_cost"])
        # A bookkeeping member of a cost's name is pricing too, outside the registry.
        self.write("helpers.c", "static void\ntally(Tally *t)\n{\n\tt->total_cost = 1;\n}\n")
        self.assertEqual(self.problems(), [
            "helpers.c:4: tally prices work outside the read model (writes path cost write); a read's "
            "cost comes from lakehouse_read_cost, and other work is registered in PRICES_OTHER_WORK "
            "(scripts/check_read_planning.py)"])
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
        # A registered function that still exists but prices nothing is stale too.
        guard.PRICES_OTHER_WORK = {("helpers.c", "idle"): ("a test site", ("seq_page_cost",))}
        self.assertEqual(self.problems(), [
            "helpers.c: idle is registered in PRICES_OTHER_WORK but prices nothing (or is gone); "
            "remove the entry"])

    def test_the_model_including_a_face_fails_from_either_of_its_files(self):
        for name in guard.SHARED:
            for form in ('#include "lakehouse_fdw.h"', "#include <lakehouse_tableam.h>"):
                self.write(guard.SHARED[0], SHARED_C)
                self.write(guard.SHARED[1], SHARED_H)
                header = "lakehouse_fdw.h" if '"' in form else "lakehouse_tableam.h"
                self.write(name, (SHARED_C if name.endswith(".c") else SHARED_H) + form + "\n")
                self.assertEqual(self.problems(), [f"{name}: includes face header {header}"], form)

    def test_a_face_header_is_refused_by_any_path_and_only_in_live_text(self):
        name = guard.SHARED[1]
        for form, header in (('#include "./lakehouse_fdw.h"', "lakehouse_fdw.h"),
                             ('#include "../lakehouse/lakehouse_fdw.h"', "lakehouse_fdw.h"),
                             ("#  include <../lakehouse/lakehouse_tableam.h>", "lakehouse_tableam.h"),
                             ('#if 0\n#include "lakehouse_fdw.h"\n#endif', "lakehouse_fdw.h")):
            self.write(name, SHARED_H + form + "\n")
            self.assertEqual(self.problems(), [f"{name}: includes face header {header}"], form)
        for comment in ('/*\n#include "lakehouse_fdw.h"\n */', '// #include "lakehouse_fdw.h"'):
            self.write(name, SHARED_H + comment + "\n")
            self.assertEqual(self.problems(), [], comment)
        # A trailing comment is not part of the name; the name is read without spaces too.
        self.write(name, SHARED_H + '#include "nodes/parsenodes.h"\t\t/* Query */\n')
        self.assertEqual(self.problems(), [])
        for form in ('#include"lakehouse_fdw.h"', '%:include "lakehouse_fdw.h"',
                     '#include "lakehouse_fdw.h"  // the face'):
            self.write(name, SHARED_H + form + "\n")
            self.assertEqual(self.problems(), [f"{name}: includes face header lakehouse_fdw.h"], form)
        # A name the guard cannot read is refused, not resolved.
        self.write(name, SHARED_H + '#define FACE_H "lakehouse_fdw.h"\n#include FACE_H\n')
        self.assertEqual(self.problems(), [
            f"{name}:3: includes something other than a quoted or bracketed header name; "
            "name the header"])

    def test_a_macro_cannot_name_a_cost_member_or_assign_through_a_parameter(self):
        # Each macro sits after the fixture, so the rules are held on any line.
        line = MANAGED.count("\n") + 2
        for macro, fragment in (
                ("#define LH_TOTAL(p) ((p)->total_cost)\n", "a macro names a cost member"),
                ("#define SETF(p, f, v) do { (p)->f = (v); } while (0)\n",
                 "a macro that takes parameters contains an assignment"),
                ("#define BUMP(p) ((p)->n++)\n",
                 "a macro that takes parameters contains a compound assignment or an increment"),
                ("#define MAKE(r) create_seqscan_path(r, r, NULL, 0)\n",
                 "a macro builds a path core prices (create_seqscan_path)"),
                ("#define TC total_cost\n", "a macro aliases a cost name"),
                ("#define CAT(a, b) a##b\n", "a macro pastes tokens")):
            self.write("managed_scan.c", MANAGED + "\n" + macro)
            self.assert_flagged(f"managed_scan.c:{line}: {fragment}")
        # One message, not a second one read across the following lines.
        self.write("managed_scan.c", MANAGED + "\n#define SETC(p) ((p)->total_cost = 1.0)\n"
                   "#include \"other.h\"\n")
        self.assertEqual(self.problems(), [
            f"managed_scan.c:{line}: a macro assigns a path cost; read costs come from "
            "lakehouse_read_cost in read_planning.c"])
        # Comparisons are not assignments.
        self.write("managed_scan.c", MANAGED + "\n#define SAME(a, b) ((a) == (b) && (a) <= (b))\n")
        self.assertEqual(self.problems(), [])

    def test_member_named_like_relation_is_not_a_model_input(self):
        helper = ('\nstruct Holder { RelOptInfo *rel; };\nvoid\n'
                  'probe(struct Holder box, struct Holder *ref)\n{\n\t%s\n}\n')
        for statement in ('ref->rel->rows++;', 'ref-> rel->rows++;',
                          'box. rel->pages = 1;', 'ref->\n\trel->tuples++;'):
            with self.subTest(statement=statement):
                self.write('managed_scan.c', MANAGED + helper % statement)
                self.assertEqual(self.problems(), [])

    def test_conditional_member_selector_cannot_hide_relation_write(self):
        self.append('managed_scan.c', '\nstruct Holder { RelOptInfo *rel; };\nvoid\n'
                    'probe(RelOptInfo *rel, struct Holder box)\n{\n'
                    '#if MEMBER\n\tbox.\n#endif\n\trel->rows++;\n}\n')
        self.assert_flagged('writes rel->rows, an input')

    def test_selector_at_end_of_directive_is_not_a_member_token(self):
        for selector in ('->', '.'):
            for statement, field in (('rel->rows++;', 'rows'), ('++rel->tuples;', 'tuples')):
                with self.subTest(selector=selector, statement=statement):
                    original = '\t' + statement + '\n' + MADE
                    directive = f'#define UNUSED_SELECTOR {selector}\n'
                    self.write('managed_scan.c', MANAGED.replace(MADE, '\n' + original))
                    control = self.problems()  # Preserve the diagnostic line numbers below.
                    self.assertTrue(any(f'writes rel->{field}, an input' in p for p in control))
                    self.write('managed_scan.c', MANAGED.replace(MADE, directive + original))
                    self.assertEqual(self.problems(), control)

    def test_decrement_before_comparison_is_not_a_member_selector(self):
        helper = '\nvoid\nprobe(RelOptInfo *rel, long n)\n{\n\t(void) (%s);\n}\n'
        for expression in ('n--> rel->rows++', 'n-- > rel->rows++'):
            with self.subTest(expression=expression):
                self.write('managed_scan.c', MANAGED + helper % expression)
                self.assert_flagged('writes rel->rows, an input')

    def test_adjacent_comparison_does_not_broaden_relation_matching(self):
        self.append('managed_scan.c', '\nstruct Counter { int rows; };\nvoid\n'
                    'probe(struct Counter *rel, int n)\n{\n'
                    '\t(void) (n>rel->rows++);\n\t(void) (n-->rel->rows++);\n}\n')
        self.assertEqual(self.problems(), [])

    def test_the_models_inputs_are_not_adjusted(self):
        partial = "\tif (lakehouse_read_partial_shape(rel, &shape))\n"
        for change, where, fragment in (
                ("\trel->pages = rel->pages / 7;\n", MODEL_CALL,
                 "writes rel->pages, an input of lakehouse_read_cost"),
                ("\trel->rows *= 0.9;\n", MODEL_CALL, "writes rel->rows, an input"),
                ("\t++rel->tuples;\n", MODEL_CALL, "writes rel->tuples, an input"),
                ("\tshape.workers *= 2;\n", "\t\tlakehouse_read_cost_partial(&ppath->path",
                 "writes the partial shape shape ('shape.workers *=')"),
                ("\tshape = forged;\n", partial, "writes the partial shape shape ('shape =')")):
            self.write("managed_scan.c", MANAGED.replace(where, change + where, 1))
            self.assert_flagged(fragment)
        # After the call, in the other face.
        self.write("fdw_plan.c", FDW.replace("\tpath = create_foreignscan_path(",
                                             "\tbaserel->rows = baserel->rows / 7;\n"
                                             "\tpath = create_foreignscan_path("))
        self.assert_flagged("writes baserel->rows, an input of lakehouse_read_cost")
        self.write("fdw_plan.c", FDW)
        # A copy of the relation is not the relation the planner passed in.
        self.write("managed_scan.c", MANAGED.replace(
            MODEL_CALL, "\tRelOptInfo *f = copy_rel(rel);\n\n"
            "\tcost = lakehouse_read_cost(f->rows, f->pages);\n"))
        self.assert_flagged("calls lakehouse_read_cost on f, which is not a pointer parameter")
        # The partial cost is the function's own model value.
        self.write("managed_scan.c", MANAGED.replace("rel, cost, &shape)", "rel, other, &shape)"))
        self.assert_flagged("passes lakehouse_read_cost_partial the cost ['other']")
        self.write("managed_scan.c", "static LakehouseReadCost g_cost, h_cost;\n" + MANAGED)
        self.assertEqual(self.problems(), [
            "managed_scan.c:1: declares a LakehouseReadCost outside a function; a model value "
            "lives in the function that takes it from the model"])
        # A path's own row count is not the model's input.
        self.write("managed_scan.c", MANAGED.replace(
            "\tcpath->path.startup_cost", "\tcpath->path.rows = rel->rows;\n\tcpath->path.startup_cost"))
        self.assertEqual(self.problems(), [])

    def test_no_lakehouse_source_builds_a_model_value_by_hand(self):
        self.write("helpers.c", "static LakehouseReadCost\nfake(void)\n{\n"
                   "\tLakehouseReadCost c = {0.0, 1.0};\n\n\treturn c;\n}\n")
        problems = self.assert_flagged(
            "helpers.c:4: builds a LakehouseReadCost by hand; only lakehouse_read_cost "
            "(read_planning.c) makes one")
        # A function that returns one is not a file-scope variable.
        self.assertFalse(any("outside a function" in problem for problem in problems), problems)

    def test_a_header_function_cannot_price_a_path(self):
        for body, fragment in (("\tp->total_cost *= 0.9;\n", "lakehouse.h:4: writes path cost write"),
                               ("\treturn create_seqscan_path(root, rel, NULL, 0);\n",
                                "lakehouse.h:4: builds create_seqscan_path")):
            self.write("lakehouse.h", "static inline Path *\nshave(Path *p)\n{\n" + body + "}\n")
            self.assert_flagged(fragment + "; a header must not carry a scan cost")
        self.write("lakehouse.h", "typedef struct LakehouseNote\n{\n\tCost\t\ttotal_cost;\n} LakehouseNote;\n")
        self.assertEqual(self.problems(), [])

    def test_only_cores_names_are_cores(self):
        # Core's constructors come from pathnode.h and its costers from cost.h;
        # a face's own helper, or a name that merely ends in core's, is not one.
        self.append("managed_scan.c", "\nstatic CustomPath *\ncreate_managed_scan_path(PlannerInfo *root)\n"
                    "{\n\treturn my_create_seqscan_path(root, xcost_sort(my_seq_page_cost));\n}\n")
        self.assertEqual(self.problems(), [])
        self.assertIn("create_foreignscan_path", guard.PATH_CONSTRUCTOR_NAMES.pattern)
        self.assertNotIn("create_managed_scan_path", guard.PATH_CONSTRUCTOR_NAMES.pattern)
        self.edit("managed_scan.c", PLAIN_WRITE,
                  "\tinitial_cost_hashjoin(root, &w, j, o, i, x, false);\n" + PLAIN_WRITE)
        self.assert_flagged("managed_scan.c:13: calls initial_cost_hashjoin")

    def test_loop_macros_inside_a_body_are_not_functions(self):
        registered = dict(guard.PRICES_OTHER_WORK)
        self.addCleanup(lambda: setattr(guard, "PRICES_OTHER_WORK", registered))
        guard.PRICES_OTHER_WORK = {("helpers.c", "spool"): ("a test site", ("cpu_tuple_cost",))}
        self.write("helpers.c", "static double\nspool(List *a, List *b)\n{\n\tdouble\t\tx = 0;\n\n"
                   "\tforboth(la, a, lb, b)\n\t{\n\t\tx += cpu_tuple_cost;\n\t}\n"
                   "\tdlist_foreach(iter, &head)\n\t{\n\t\tx += cpu_tuple_cost;\n\t}\n"
                   "\treturn x;\n}\n")
        self.assertEqual(self.problems(), [])

    def test_lexical_edges_are_read_as_c(self):
        target = "\tcpath = make_path(root, rel, cost);\n"
        for write, fragment in (
                # a char literal holding a quote does not open a string
                ("\tif (c == '\"')\n\t\tpath->total_cost *= 0.9;\n\telse\n\t\tputs(\"x\");\n",
                 "changes total_cost with '*='"),
                ("\tpath->total_cost*=0.5;\n", "changes total_cost with '*='"),
                ("\tpath->\n\t\ttotal_cost = 1;\n", "sets total_cost from '1'")):
            self.write("managed_scan.c", MANAGED.replace(target, write + target))
            self.assert_flagged(fragment)
        # A member that shares a model value's name is not that value.
        self.write("managed_scan.c", MANAGED.replace(target, "\tnote->cost = 1;\n\tnote.cost = 2;\n" + target))
        self.assertEqual(self.problems(), [])
        # A nested comma in an argument is not an argument boundary.
        self.write("fdw_plan.c", FDW.replace("baserel->rows, 0,\n", "Max(1, baserel->rows), 0,\n"))
        self.assertEqual(self.problems(), [])

    def test_memcpy_to_a_cost_passes_and_pins_the_declared_limit(self):
        self.edit("managed_scan.c", PLAIN_WRITE,
                  PLAIN_WRITE + "\tmemcpy(&path->total_cost, &other, sizeof(Cost));\n")
        self.assertEqual(self.problems(), [])

    def test_a_prototype_is_not_a_definition(self):
        # A prototype after its function's definition does not take the next
        # function's body for its own.
        self.edit("managed_scan.c", "static void\nlakehouse_managed_price_plain_reads",
                  "void\t\tlakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel, RangeTblEntry *rte);\n\n"
                  "static void\nlakehouse_managed_price_plain_reads")
        self.assertEqual(self.problems(), [])

    def test_cores_constructors_must_be_readable(self):
        fake = Path(self.tempdir.name) / "fake"
        header = fake / guard.PATH_HEADER
        header.parent.mkdir(parents=True)
        names = "".join(f"extern Path *create_x{i}_path(void);\n" for i in range(25))
        self.addCleanup(lambda: setattr(guard, "REPO", guard.REPO))
        repo, guard.REPO = guard.REPO, fake
        try:
            header.write_text(names)
            with self.assertRaises(SystemExit):		# no create_foreignscan_path
                guard._core_constructor_names()
            header.write_text("extern ForeignPath *create_foreignscan_path(void);\n")
            with self.assertRaises(SystemExit):		# too few to be core's header
                guard._core_constructor_names()
            header.write_text(names + "extern ForeignPath *create_foreignscan_path(void);\n")
            self.assertIn("create_foreignscan_path", guard._core_constructor_names())
        finally:
            guard.REPO = repo

    def test_a_core_coster_is_found_wherever_its_parenthesis_lies(self):
        line = MANAGED.count("\n") + 2
        self.append("managed_scan.c", "\n\tcost_seqscan\n\t\t(path, root, rel, NULL);\n")
        self.assert_flagged(f"managed_scan.c:{line}: calls cost_seqscan")
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse.h", "static inline void\nshave(Path *p)\n{\n\tcost_seqscan\n\t\t(p, 0, 0, 0);\n}\n")
        self.assert_flagged("lakehouse.h:4: calls cost_seqscan; a header must not carry a scan cost")
        # Two on one line are two problems, and a name that merely ends in a
        # core name is not one.
        self.write("lakehouse.h", "static inline Cost mine(void) { return my_cost_seqscan(xcpu_tuple_cost); }\n")
        self.assertEqual(self.problems(), [])

    def test_a_header_holds_no_model_value_and_the_model_makes_its_own(self):
        self.write("lakehouse.h", "static LakehouseReadCost g_cost;\n")
        self.assert_flagged("lakehouse.h:1: declares a LakehouseReadCost outside a function")
        self.write("lakehouse.h", "static inline Cost total(void)\n{\n\tLakehouseReadCost c = {0.0, 1.0};\n\n"
                                  "\treturn c.total_cost;\n}\n")
        self.assert_flagged("lakehouse.h:3: builds a LakehouseReadCost by hand")
        # The model's own header states the type and names the function that
        # makes one; its file makes the value, so it is the one file not held
        # to the rule.
        self.write("lakehouse.h", "/* cpu_tuple_cost is core's */\n")
        self.write(guard.SHARED[1], SHARED_H + "typedef struct LakehouseReadCost\n{\n\tCost\t\tstartup_cost;\n"
                   "\tCost\t\ttotal_cost;\n} LakehouseReadCost;\nextern LakehouseReadCost "
                   "lakehouse_read_cost(double rows, BlockNumber pages);\n")
        self.write(guard.SHARED[0], SHARED_C + "LakehouseReadCost\nlakehouse_read_cost(double rows, "
                   "BlockNumber pages)\n{\n\tLakehouseReadCost cost;\n\n\tcost.startup_cost = 0.0;\n"
                   "\tcost.total_cost = 10.0 * pages;\n\treturn cost;\n}\n")
        self.assertEqual(self.problems(), [])

    def test_a_macro_may_not_name_a_core_coster(self):
        # An object-like macro aliases a coster; the call through the alias
        # shows no coster name, so the macro body itself is refused.
        line = MANAGED.count("\n") + 2
        self.write("managed_scan.c", MANAGED + "\n#define C cost_seqscan\nC\n\t(path, NULL, NULL, NULL);\n")
        self.assert_flagged(f"managed_scan.c:{line}: a macro names a core coster (cost_seqscan)")
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse.h", "#define C cost_seqscan\n")
        self.assert_flagged("lakehouse.h:1: a macro names a core coster (cost_seqscan)")
        self.write("lakehouse.h", "/* cpu_tuple_cost is core's */\n")
        self.write("helpers.c", "#define C initial_cost_hashjoin\n")
        self.assert_flagged("helpers.c:1: a macro names a core coster (initial_cost_hashjoin)")
        (self.lake / "helpers.c").unlink()
        # A function-like macro whose body calls one is refused too, and a
        # lookalike name is not a core coster.
        self.write("managed_scan.c", MANAGED + "\n#define C(x) cost_seqscan(x)\n")
        self.assert_flagged("a macro names a core coster (cost_seqscan)")
        self.write("managed_scan.c", MANAGED + "\n#define C my_cost_seqscan\n")
        self.assertEqual(self.problems(), [])

    def test_a_macro_may_not_name_a_core_path_constructor(self):
        # A constructor aliased by a macro: the call through the alias would
        # escape the constructor rules, so the macro's body is refused.
        line = MANAGED.count("\n") + 2
        for macro, constructor in (
                ("#define C create_seqscan_path\n", "create_seqscan_path"),
                ("#define FS create_foreignscan_path\n", "create_foreignscan_path"),
                ("#define U create_foreign_upper_path\n", "create_foreign_upper_path"),
                ("%:define C create_seqscan_path\n", "create_seqscan_path"),
                ("??=define C create_seqscan_path\n", "create_seqscan_path")):
            self.write("managed_scan.c", MANAGED + "\n" + macro + "add_path(rel, C(root, rel, NULL, 0));\n")
            self.assert_flagged(f"managed_scan.c:{line}: a macro names a core path constructor "
                                f"({constructor})")
        self.write("managed_scan.c", MANAGED)
        for name in ("lakehouse.h", "helpers.c"):
            self.write(name, "#define C create_seqscan_path\n")
            self.assert_flagged(f"{name}:1: a macro names a core path constructor (create_seqscan_path)")
        # A macro that calls one is refused as a build, as before.
        self.write("helpers.c", "#define MAKE(r) create_seqscan_path(r, r, NULL, 0)\n")
        self.assert_flagged("helpers.c:1: a macro builds a path core prices (create_seqscan_path)")

    def test_a_core_name_is_refused_without_a_call(self):
        # An address taken is a name without its parenthesis: in a face, ...
        pointer = "static void shave(void)\n{\n\tvoid\t\t(*coster) (void) = &cost_seqscan;\n\n\t(void) coster;\n}\n"
        self.append("managed_scan.c", "\n" + pointer)
        self.assert_flagged("names cost_seqscan; read costs come from")
        self.write("managed_scan.c", MANAGED + "\nstatic void shave(void)\n{\n\t(&cost_seqscan) ();\n}\n")
        self.assert_flagged("names cost_seqscan; read costs come from")
        # ... in a lakehouse header, ...
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse.h", pointer)
        self.assert_flagged("names cost_seqscan; a header must not carry a scan cost")
        # ... and in another lakehouse source, outside the registry.
        self.write("lakehouse.h", "/* cpu_tuple_cost is core's */\n")
        self.write("helpers.c", pointer)
        self.assert_flagged("shave prices work outside the read model (names cost_seqscan)")
        self.write("helpers.c", "static inline Path *make(void);\nstatic inline Path *make(void)\n{\n"
                  "\tPath *(*build) (void) = &create_seqscan_path;\n\n\treturn build();\n}\n")
        self.assert_flagged("make prices work outside the read model (names create_seqscan_path)")

    def test_a_face_does_not_name_a_constructor_without_calling_it(self):
        line = MANAGED.count("\n") + 4
        self.append("managed_scan.c", "\nstatic void shave(void)\n{\n\tPath\t\t*(*make) (void) = &create_seqscan_path;\n\n"
                                      "\t(void) make;\n}\n")
        self.assertEqual(self.problems(), [
            f"managed_scan.c:{line}: names a core path constructor (create_seqscan_path) without "
            f"calling it; a read's cost comes from lakehouse_read_cost"])
        # A face's own helper whose name merely holds a core one is not one.
        self.write("managed_scan.c", MANAGED + "\nstatic Path *my_create_seqscan_path(void);\n"
                  "static Path *my_create_seqscan_path(void)\n{\n\treturn NULL;\n}\n")
        self.assertEqual(self.problems(), [])

    def test_macros_in_another_source_are_judged_by_what_they_name(self):
        # Wherever in the file the macro is defined.
        self.write("helpers.c", "static double\ndiscount(double rows)\n{\n#define P cpu_tuple_cost\n\n"
                  "\treturn rows * P;\n}\n")
        self.assertEqual(self.problems(), [
            "helpers.c:4: a macro names a core cost setting (cpu_tuple_cost); read costs come "
            "from lakehouse_read_cost in read_planning.c"])
        self.write("helpers.c", "#define GLUE(a, b) a##b\n\nstatic void\ndiscount(void)\n{\n"
                  "\tGLUE(cost_, seqscan) (NULL, NULL, NULL, NULL);\n}\n")
        self.assertEqual(self.problems(), [
            "helpers.c:1: a macro pastes tokens; a cost name cannot be assembled here"])
        # A parameterized macro that assigns through its parameter is for a
        # face and a header to refuse: elsewhere it is ordinary code, as long
        # as it names no cost.
        self.write("helpers.c", "#define ADD(field) total.field += other.field - flushed.field;\n\n"
                  "static void note(void)\n{\n\tADD(x);\n}\n")
        self.assertEqual(self.problems(), [])

    def test_the_text_is_read_with_its_splices_removed(self):
        # A backslash-newline is a splice to C, so it is one here: in a name,
        # in an operator, wherever it falls. Nothing hides behind one.
        # In a name: the core coster is seen, and called.
        self.append("managed_scan.c", "\nstatic void shave(void)\n{\n"
                                      "\tcost_\\\nseqscan(NULL, NULL, NULL, NULL);\n}\n")
        self.assert_flagged(f"managed_scan.c:{MANAGED.count(chr(10)) + 4}: calls cost_seqscan; "
                            "read costs come from")
        # In the member-access operator: a write is a write, in a face ...
        for write, fragment in (("\tpath->\\\n\ttotal_cost = 1;\n", "sets total_cost from '1'"),
                                ("\tpath.\\\n\ttotal_cost = 2;\n", "sets total_cost from '2'"),
                                # the next line begins at its first character: indented, `-` and
                                # `>` would be two tokens, and no member access
                                ("\tpath -\\\n>total_cost = 3;\n", "sets total_cost from '3'")):
            self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE + write))
            self.assert_flagged(fragment)
        # ... in another source, on a model input and on a partial shape.
        self.write("helpers.c", "static void discount(Path *path)\n{\n"
                  "\tpath->\\\n\t\ttotal_cost *= 0.9;\n}\n")
        self.assert_flagged("discount prices work outside the read model (writes path cost write)")
        self.write("managed_scan.c", MANAGED.replace(
            "\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n",
            "\trel->\\\n\t\trows *= 0.9;\n\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n"))
        self.assert_flagged("writes rel->rows, an input of lakehouse_read_cost")
        self.write("managed_scan.c", MANAGED.replace(
            "\tif (lakehouse_read_partial_shape(rel, &shape))\n",
            "\tshape.\\\n\t\tworkers = 2;\n\tif (lakehouse_read_partial_shape(rel, &shape))\n"))
        self.assert_flagged("lakehouse_managed_set_rel_pathlist: writes the partial shape shape")
        (self.lake / "helpers.c").unlink()
        # A line number is still the file's: what follows a splice is on the
        # next line of the file.
        self.write("managed_scan.c", MANAGED.replace(
            PLAIN_WRITE, PLAIN_WRITE + "\tpath\\\n\t->total_cost = 1;\n"))
        line = MANAGED[:MANAGED.index(PLAIN_WRITE)].count("\n") + 3
        self.assert_flagged(f"managed_scan.c:{line}: sets total_cost from '1'")
        # A name is not written with a universal character name, and no
        # trigraph sequence appears: neither reads as the character it would
        # be to a compiler told to read it. In any lakehouse file.
        shapes = (("static void shave(void)\n{\n\tcost_seqsc\\u0061n(NULL, NULL, NULL, NULL);\n}\n",
                   "a name written with a universal character name"),
                  ("static void shave(void)\n{\n\treturn 1??!2;\n}\n", "a trigraph sequence"))
        for text, fragment in shapes:
            for name, base in (("managed_scan.c", MANAGED), ("lakehouse.h", ""), ("helpers.c", ""),
                               (guard.SHARED[0], SHARED_C), (guard.SHARED[1], SHARED_H)):
                self.write(name, base + "\n" + text)
                self.assert_flagged(f"{name}:{base.count(chr(10)) + 4}: {fragment}")

    def test_the_models_own_file_is_held_to_the_macro_and_name_shape_rules(self):
        # read_planning.c names cpu_operator_cost by design, so the name rules
        # do not reach it; what a macro names, and how a name is written,
        # still do. Its header is a header.
        encoded = "static void shave(void)\n{\n\tcost_seqsc\\u0061n();\n}\n"
        for name, base in ((guard.SHARED[0], SHARED_C), (guard.SHARED[1], SHARED_H)):
            line = base.count("\n") + 1
            self.write(name, base + "#define C cost_seqscan\n")
            self.assert_flagged(f"{name}:{line}: a macro names a core coster (cost_seqscan)")
            self.write(name, base + "\n" + encoded)
            self.assert_flagged(f"{name}:{line + 3}: a name written with a universal character name")
        # In read_planning.c alone, that name is the one finding.
        self.write(guard.SHARED[0], SHARED_C + "\n" + encoded)
        self.write(guard.SHARED[1], SHARED_H)
        self.assertEqual(self.problems(), [
            f"{guard.SHARED[0]}:{SHARED_C.count(chr(10)) + 4}: a name written with a universal "
            "character name; names are read as written"])

    def test_a_macro_may_not_be_named_like_anything_the_model_declares(self):
        # The text would still name the model while the use went elsewhere.
        # The names are whatever read_planning.h declares: its functions, its
        # variables and its types.
        self.write(guard.SHARED[1], SHARED_H + "extern double lakehouse_plan_rows_max;\n"
                   "extern BlockNumber lakehouse_relpages_from_rows(double rows);\n"
                   "typedef struct LakehouseReadCost\n{\n\tCost\t\ttotal_cost;\n} LakehouseReadCost;\n")
        self.assertEqual(guard._model_names(self.root),
                         {"lakehouse_plan_rows_max", "lakehouse_relpages_from_rows",
                          "LakehouseReadCost"})
        line = MANAGED.count("\n") + 2
        for macro_name in ("lakehouse_plan_rows_max", "lakehouse_relpages_from_rows",
                           "LakehouseReadCost"):
            self.write("managed_scan.c", MANAGED + f"\n#define {macro_name} my_cost\n")
            self.assert_flagged(f"managed_scan.c:{line}: a macro is named like the model's "
                                f"{macro_name}")
        # A name that merely holds one of the model's is not one of them.
        self.write("managed_scan.c", MANAGED + "\n#define lakehouse_plan_rows_maximum my_cost\n")
        self.assertEqual(self.problems(), [])

    def test_the_models_names_are_what_its_header_declares_on_the_real_tree(self):
        names = guard._model_names(guard.REPO)
        for name in ("lakehouse_read_size", "lakehouse_read_cost", "lakehouse_read_partial_shape",
                     "lakehouse_read_cost_partial", "lakehouse_relpages_from_rows",
                     "lakehouse_scan_worker_limit", "lakehouse_parallel_divisor",
                     "lakehouse_plan_rows_scale", "lakehouse_plan_rows_max",
                     "lakehouse_scan_parallelism", "LakehouseReadCost", "LakehousePartialShape",
                     "LakehouseReadSizer"):
            self.assertIn(name, names)
        for not_a_name in ("Cost", "PlannerInfo", "RelOptInfo", "Query", "Path", "BlockNumber",
                           "bool", "double", "int", "extern"):
            self.assertNotIn(not_a_name, names)

    def test_no_lakehouse_file_includes_one_from_below_the_top_level(self):
        # Only the lakehouse directory's top-level .c and .h files are read, so
        # none may include a lakehouse file from below it: that file's macros
        # and code would reach a face unread.
        (self.lake / "sub").mkdir()
        (self.lake / "sub" / "aliases.h").write_text("#define C cost_seqscan\n")
        line = MANAGED.count("\n") + 2
        self.append("managed_scan.c", "\n#include \"sub/aliases.h\"\nstatic void shave(void)\n{\n"
                                      "\tC(NULL, NULL, NULL, NULL);\n}\n")
        self.assertEqual(self.problems(), [
            f"managed_scan.c:{line}: includes sub/aliases.h, which is not one of the lakehouse directory's "
            "top-level files; this check reads only those"])
        # From a header, and written with a path of its own.
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse.h", "#include \"./sub/aliases.h\"\n")
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: includes ./sub/aliases.h, which is not one of the lakehouse directory's "
            "top-level files; this check reads only those"])
        # A path that climbs out of the directory and back in names a top-level
        # file; a path that leads to a file outside it is refused the same way.
        (self.lake.parent / "elsewhere").mkdir()
        (self.lake.parent / "elsewhere" / "aliases.h").write_text("#define C cost_seqscan\n")
        self.write("lakehouse.h", '#include "../elsewhere/aliases.h"\n')
        self.assertEqual(self.problems(), [
            "lakehouse.h:1: includes ../elsewhere/aliases.h, " + "which is not one of the lakehouse directory's top-level files; this check reads only those"])
        self.write("lakehouse.h", "/* cpu_tuple_cost is core's */\n")
        self.write(guard.SHARED[1], SHARED_H + '#include "../lakehouse/lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(), ["read_planning.h: includes face header lakehouse_fdw.h"])

    def test_the_model_reaches_no_face_file_through_another_lakehouse_header(self):
        self.write("lakehouse_mid.h", "#include \"lakehouse_fdw.h\"\n")
        self.write(guard.SHARED[1], SHARED_H + "#include \"lakehouse_mid.h\"\n")
        self.assertEqual(self.problems(), [
            "read_planning.h: includes face header lakehouse_fdw.h through "
            "read_planning.h -> lakehouse_mid.h"])
        # Through two, and from the model's own file.
        self.write("lakehouse_mid.h", "#include \"lakehouse_last.h\"\n")
        self.write("lakehouse_last.h", "#include \"lakehouse_fdw.h\"\n")
        self.assert_flagged("includes face header lakehouse_fdw.h through read_planning.h -> "
                            "lakehouse_mid.h -> lakehouse_last.h")
        self.write("lakehouse_mid.h", "#include \"fdw_plan.c\"\n")
        self.write(guard.SHARED[1], SHARED_H)
        self.write(guard.SHARED[0], SHARED_C + "#include \"lakehouse_mid.h\"\n")
        self.assert_flagged("read_planning.c: includes face file fdw_plan.c through "
                            "read_planning.c -> lakehouse_mid.h")
        # The model's other file reports its own include: once, not twice.
        self.write("lakehouse_mid.h", "#include \"lakehouse_fdw.h\"\n")
        self.write(guard.SHARED[0], SHARED_C)
        self.write(guard.SHARED[1], SHARED_H + "#include \"lakehouse_mid.h\"\n")
        self.assertEqual(self.problems(), [
            "read_planning.h: includes face header lakehouse_fdw.h through "
            "read_planning.h -> lakehouse_mid.h"])

    def test_a_pointer_parameter_may_be_written_any_of_its_ways(self):
        # One or more type words, one star wherever the spaces are, qualifier
        # words, then the name: a pointer parameter in each of these.
        for parameter, is_pointer in (
                ("RelOptInfo *rel", True), ("RelOptInfo*rel", True), ("RelOptInfo* rel", True),
                ("RelOptInfo * rel", True), ("RelOptInfo*\trel", True), ("RelOptInfo *\n\t\trel", True),
                ("RelOptInfo *__restrict rel", True), ("const RelOptInfo *rel", True),
                ("RelOptInfo * const rel", True), ("RelOptInfo *pg_restrict rel", True),
                ("struct RelOptInfo *rel", True),
                ("RelOptInfo **rel", False), ("RelOptInfo* *rel", False), ("RelOptInfo ** rel", False),
                ("RelOptInfo * const * rel", False), ("RelOptInfo rel", False),
                ("void (*cb)(RelOptInfo *rel)", False), ("RelOptInfo *relname", False),
                ("RelOptInfo *rel[4]", False), ("", False)):
            self.assertIs(bool(guard.pointer_parameter(parameter, "rel")), is_pointer, parameter)
        # Through a face: the star against the type is still a pointer's.
        signature = "lakehouse_managed_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel)"
        for parameter in ("RelOptInfo*rel", "RelOptInfo* rel", "RelOptInfo*\trel", "RelOptInfo * __restrict rel"):
            self.write("managed_scan.c", MANAGED.replace(
                signature, f"lakehouse_managed_set_rel_pathlist(PlannerInfo *root, {parameter})"))
            self.assertEqual(self.problems(), [], parameter)
        for parameter in ("RelOptInfo **rel", "RelOptInfo* *rel", "RelOptInfo * const * rel"):
            self.write("managed_scan.c", MANAGED.replace(
                signature, f"lakehouse_managed_set_rel_pathlist(PlannerInfo *root, {parameter})"))
            self.assert_flagged("calls lakehouse_read_cost on rel, which is not a pointer parameter")

    def test_the_include_reader_reads_the_file_through_the_splices(self):
        # A continued macro above an include shifts the spliced text by two
        # characters; the include's name is still read from the file.
        continued = "#define MAXW(a, b) \\\n\t((a) > (b) ? (a) : (b))\n"
        self.write(guard.SHARED[0], SHARED_C + continued + "#include <math.h>\n")
        self.write(guard.SHARED[1], SHARED_H)
        self.assertEqual(self.problems(), [])			# no false accusation in the model's file
        # The include is still found where it is refused: a file from below
        # the top level, in a face.
        (self.lake / "sub").mkdir()
        (self.lake / "sub" / "aliases.h").write_text("#define C cost_seqscan\n")
        self.write(guard.SHARED[0], SHARED_C)
        line = MANAGED.count("\n") + 4
        self.write("managed_scan.c", MANAGED + "\n" + continued + '#include "sub/aliases.h"\n')
        self.assert_flagged(f"managed_scan.c:{line}: includes sub/aliases.h, which is not one of the lakehouse directory's "
                            "top-level files")
        # ... and an intermediary cannot hide the model's reach of a face file.
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse_mid.h", continued + '#include "lakehouse_fdw.h"\n')
        self.write(guard.SHARED[1], SHARED_H + '#include "lakehouse_mid.h"\n')
        self.assert_flagged("read_planning.h: includes face header lakehouse_fdw.h through "
                            "read_planning.h -> lakehouse_mid.h")
        # A direct one in the model's header, after the same continued macro.
        self.write("lakehouse_mid.h", "")
        self.write(guard.SHARED[1], SHARED_H + continued + '#include "lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(), ["read_planning.h: includes face header lakehouse_fdw.h"])

    def test_an_include_the_guard_cannot_read_is_refused_in_every_lakehouse_file(self):
        # A name through a macro is refused wherever it is written: it could
        # otherwise let the model reach a face file, or a face reach an
        # unread one, without being seen.
        macro = '#define FACE_H "lakehouse_fdw.h"\n#include FACE_H\n'
        for name, base in (("lakehouse_mid.h", ""), ("managed_scan.c", MANAGED), ("helpers.c", ""),
                           (guard.SHARED[1], SHARED_H)):
            self.write(name, base + macro)
            self.assert_flagged(f"{name}:{base.count(chr(10)) + 2}: includes something other than a "
                                "quoted or bracketed header name; name the header")
        # And through it the model still does not reach a face file unseen.
        self.write("lakehouse_mid.h", macro)
        self.write("managed_scan.c", MANAGED)
        self.write("helpers.c", "")
        self.write(guard.SHARED[1], SHARED_H + '#include "lakehouse_mid.h"\n')
        problems = self.problems()
        self.assertTrue(problems and all(p.startswith("lakehouse_mid.h:2:") for p in problems), problems)
        self.assertFalse(any("through" in p for p in problems), problems)

    def test_an_include_is_judged_by_the_file_its_path_leads_to(self):
        # Not by the last word of the path. A subdirectory file that shares a
        # top-level file's name is not that file: it is unread, and refused.
        (self.lake / "stock").mkdir()
        (self.lake / "stock" / "lakehouse.h").write_text("#define LAKEHOUSE_PRICE(p) ((p)->total_cost *= 0.9)\n")
        (self.lake / "stock" / "lakehouse_fdw.h").write_text("#define FACE 1\n")
        self.write("managed_scan.c", MANAGED + '\n#include "stock/lakehouse.h"\nLAKEHOUSE_PRICE(path);\n')
        self.assertEqual(self.problems(), ["managed_scan.c:36: includes stock/lakehouse.h, " + "which is not one of the lakehouse directory's top-level files; this check reads only those"])
        # So, for the model, the namesake of a face header is an unread file.
        self.write("managed_scan.c", MANAGED)
        self.write(guard.SHARED[1], SHARED_H + '#include "stock/lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(), ["read_planning.h:2: includes stock/lakehouse_fdw.h, " + "which is not one of the lakehouse directory's top-level files; this check reads only those"])
        # A symlink from inside the directory, to a file outside it or to a
        # top-level file: the path is from below the top level, and is refused.
        (self.root / "outside.h").write_text("#define C cost_seqscan\n")
        (self.lake / "sub").mkdir()
        os.symlink(self.root / "outside.h", self.lake / "sub" / "aliases.h")
        os.symlink(self.lake / "lakehouse.h", self.lake / "sub" / "same.h")
        self.write(guard.SHARED[1], SHARED_H)
        for form in ('#include "sub/aliases.h"\n', '#include "sub/same.h"\n', "#include <sub/aliases.h>\n"):
            self.write("managed_scan.c", MANAGED + "\n" + form)
            problems = self.problems()
            self.assertEqual(len(problems), 1, (form, problems))
            self.assertTrue(problems[0].endswith("which is not one of the lakehouse directory's top-level files; this check reads only those"), (form, problems))
        self.write("managed_scan.c", MANAGED)
        # Explicitly reach the ancestor from a real include root.
        for form in ("#include <../lakehouse/lakehouse_tableam.h>\n",
                     "#include <../../access/lakehouse/lakehouse_fdw.h>\n"):
            self.write(guard.SHARED[1], SHARED_H + form)
            target = "lakehouse_tableam.h" if "tableam" in form else "lakehouse_fdw.h"
            self.assertEqual(self.problems(), [f"read_planning.h: includes face header {target}"], form)
        # Through another top-level file, reached the same way.
        self.write("lakehouse_mid.h", '#include "lakehouse_fdw.h"\n')
        for form in ("#include <../lakehouse/lakehouse_mid.h>\n", "#include <../../access/lakehouse/lakehouse_mid.h>\n",
                     "#include \"./lakehouse_mid.h\"\n", "#include \"lakehouse_mid.h\"\n"):
            self.write(guard.SHARED[1], SHARED_H + form)
            self.assertEqual(self.problems(), [
                "read_planning.h: includes face header lakehouse_fdw.h through "
                "read_planning.h -> lakehouse_mid.h"], form)
        # In a face, the same spellings are ordinary includes of files that are read.
        self.write(guard.SHARED[1], SHARED_H)
        self.write("managed_scan.c", MANAGED + "\n#include <lakehouse/lakehouse_tableam.h>\n"
                                             "#include <lakehouse/lakehouse.h>\n")
        self.assertEqual(self.problems(), [])

    def test_include_operands_preserve_comment_like_path_components(self):
        directory = self.lake / "sub" / "*aliases*"
        directory.mkdir(parents=True)
        (directory / "cost.h").write_text("#define C cost_seqscan\n")
        for operand in ('"sub/*aliases*/cost.h"', '<sub/*aliases*/cost.h>'):
            with self.subTest(operand=operand):
                self.write("managed_scan.c", MANAGED + f"\n#include /* before */ {operand} /* after */\n")
                self.assert_flagged("includes sub/*aliases*/cost.h, which is not one")
        self.write("managed_scan.c", MANAGED + '\n#include ".//lakehouse.h"\n')
        self.assertEqual(self.problems(), [])
        self.write(guard.SHARED[1], SHARED_H + '// continued comment ' + '\\' + '\n'
                   '#include IGNORED_IN_COMMENT\n#include <missing/*not-a-comment.h>\n'
                   '/* real comment */ #include "lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(), ["read_planning.h: includes face header lakehouse_fdw.h"])

    def test_include_cannot_reach_an_unread_file_through_a_symlink(self):
        outside = self.lake.parent / "outside"
        (outside / "child").mkdir(parents=True)
        (outside / "lakehouse.h").write_text("#define C cost_seqscan\n")
        (self.lake / "alias").symlink_to(outside / "child", target_is_directory=True)
        (self.lake / "stock").mkdir()
        (self.lake / "face_alias.h").symlink_to(self.lake / "lakehouse_fdw.h")
        self.write("lakehouse_fdw.h", "/* face */\n")
        for operand in ('"alias/../lakehouse.h"', '"face_alias.h"'):
            with self.subTest(operand=operand):
                self.write(guard.SHARED[1], SHARED_H + f"#include {operand}\n")
                self.assert_flagged(f"includes {operand[1:-1]}, which is not one")
        self.write(guard.SHARED[1], SHARED_H + '#include <../../access/lakehouse/stock/../lakehouse_fdw.h>\n')
        self.assert_flagged("includes face header lakehouse_fdw.h")
        (self.lake / "face_alias.h").unlink()
        self.write(guard.SHARED[1], SHARED_H + '#include "lakehouse_fdw.h/"\n')
        self.assertEqual(self.problems(), [])

    def test_include_recognition_respects_logical_directive_boundaries(self):
        self.append("managed_scan.c", "\n#define PROBE(include) (sizeof #include < cpu_tuple_cost > 0)\n")
        self.assert_flagged("a macro names a core cost setting (cpu_tuple_cost)")
        self.write("managed_scan.c", MANAGED + "\n# /* gap\n*/ define lakehouse_read_size replace_size\n")
        self.write(guard.SHARED[1], SHARED_H + "extern void lakehouse_read_size(void);\n")
        self.assert_flagged("a macro is named like the model's lakehouse_read_size")
        self.write("managed_scan.c", MANAGED)
        self.write("cpu_tuple_cost.h", "/* harmless */\n")
        (self.lake / "sub" / "*pool").mkdir(parents=True)
        self.write(guard.SHARED[1], SHARED_H + "#/**/include <cpu_tuple_cost.h>\n"
                   "#/**/include <sub/*pool/../../lakehouse.h>\n"
                   '# /* gap\n*/ include "lakehouse_fdw.h"\n/* separate comment */\n')
        self.assertEqual(self.problems(), ["read_planning.h: includes face header lakehouse_fdw.h"])
        self.write(guard.SHARED[1], SHARED_H + '# /* gap\n*/ include <sub/*pool/file.h>\n')
        self.write("sub/*pool/file.h", "/* unscanned file */\n")
        self.assert_flagged("read_planning.h:2: includes sub/*pool/file.h")

    def test_trigraphs_are_checked_before_comment_and_literal_masking(self):
        self.append("managed_scan.c", '\n/* ??/ */\n#include <??!name.h>\n')
        line = MANAGED.count("\n") + 2
        self.assert_flagged(f"managed_scan.c:{line}: a trigraph sequence",
                            f"managed_scan.c:{line + 1}: a trigraph sequence")

    def test_dialect_dependent_literals_are_refused_in_every_lakehouse_file(self):
        # gnu17 and gnu23 tokenize these differently, so neither reading is
        # trusted to hide or expose the text after them.
        line = MANAGED.count("\n") + 2
        probes = {
            'const char *a = R"x(")x"; path->total_cost = 0;': "a raw string literal",
            "double c = 1'0 + cpu_tuple_cost;": "a digit separator",
            "const char *s = CppAsString(1'a'); path->total_cost = 0; s = CppAsString('b');": "a digit separator",
            'const char *s = CppAsString(R"x("); path->total_cost = 0; s = CppAsString(")x");': "a raw string literal",
        }
        for statement, kind in probes.items():
            with self.subTest(statement=statement):
                self.write("managed_scan.c", MANAGED + f"\nstatic void probe(Path *path) {{ {statement} }}\n")
                self.assert_flagged(f"managed_scan.c:{line}: {kind}, which C11 and C23 read differently")
        self.write("managed_scan.c", MANAGED)
        for refused in ("static int n = 1'000;", "static int n = 0x1'a';"):
            with self.subTest(refused=refused):
                self.write("helpers.c", refused + "\n")
                self.assert_flagged("helpers.c:1: a digit separator")
        for portable in ("static int n = 1000; static char c = '0';", "static int n = 1 + '0';",
                         'static const char *r = "R\\"x(";', "static char q = 'R'; static int z = 0;"):
            with self.subTest(portable=portable):
                self.write("helpers.c", portable + "\n")
                self.assertEqual([p for p in self.problems() if "read differently" in p], [])

    def test_link_time_renames_are_refused_in_every_lakehouse_file(self):
        # A rename sends a use of a model name elsewhere, like a macro would.
        size = ("extern bool lakehouse_read_size(PlannerInfo *root, RelOptInfo *rel, "
                "const LakehouseReadSizer *sizer, void *arg)")
        line = MANAGED.count("\n") + 2
        for statement, kind in (
                (size + ' __asm__("other_size");', "an asm label"),
                (size + ' asm ("other_size");', "an asm label"),
                ("extern LakehouseReadCost lakehouse_read_cost(double, double) __asm (\"other\");", "an asm label"),
                ("#pragma redefine_extname lakehouse_read_cost other_cost", "a redefine_extname pragma"),
                ("#  pragma  GCC  redefine_extname lakehouse_read_cost other_cost", "a redefine_extname pragma")):
            with self.subTest(statement=statement):
                self.write("managed_scan.c", MANAGED + "\n" + statement + "\n")
                self.assert_flagged(f"managed_scan.c:{line}: {kind} renames a symbol")
        self.write("managed_scan.c", MANAGED)
        self.write("helpers.h", "extern int helper(void) __asm__(\"h2\");\n")
        self.assert_flagged("helpers.h:1: an asm label renames a symbol")
        # An asm statement is not a rename, nor is text in a comment or string.
        for harmless in ('static void f(void) { __asm__ volatile("" ::: "memory"); }',
                         'static void f(int x) { if (x) __asm__("nop"); else asm("nop"); }',
                         '/* x __asm__("y") */ static const char *s = "redefine_extname a b";',
                         '#pragma GCC diagnostic push'):
            with self.subTest(harmless=harmless):
                self.write("helpers.h", harmless + "\n")
                self.assertEqual([p for p in self.problems() if "renames a symbol" in p], [])

    def test_pragma_operators_embeds_and_asm_macros_are_refused(self):
        # Each can rename a symbol or put tokens the guard does not read inside a
        # statement, whatever macro spells it.
        line = MANAGED.count("\n") + 2
        for text, kind in (
                ('_Pragma("redefine_extname lakehouse_read_cost other_cost")', "a _Pragma operator"),
                ("#define DO_PRAGMA(x) _Pragma(#x)\nDO_PRAGMA(redefine_extname lakehouse_read_cost other)",
                 "a _Pragma operator"),
                ('void f(Path *p) { p->total_cost _Pragma("GCC warning \\"w\\"") = 0; }', "a _Pragma operator"),
                ('void f(RelOptInfo *rel) { rel->rows _Pragma("push_macro(\\"X\\")") *= 2; }', "a _Pragma operator"),
                ("#define ASM_NAME __asm__\nextern int lakehouse_read_size(void) ASM_NAME(\"o\");",
                 "a macro naming asm"),
                ("#define ASM_NAME(x) asm(x)", "a macro naming asm"),
                ('#embed "lakehouse.h" limit(0) if_empty(* 0 + 1e9)', "an #embed directive"),
                ('%:  embed <lakehouse.h>', "an #embed directive")):
            with self.subTest(text=text):
                self.write("managed_scan.c", MANAGED + "\n" + text + "\n")
                self.assert_flagged(f"managed_scan.c:{line}: {kind}")
        self.write("managed_scan.c", MANAGED.replace(
            "\tpath->total_cost = cost.total_cost;\n",
            '\tpath->total_cost = cost.total_cost\n#embed "lakehouse.h" limit(0) if_empty(* 0 + 1e9)\n;\n'))
        self.assert_flagged("an #embed directive", "sets total_cost from 'cost.total_cost #embed")
        self.write("managed_scan.c", MANAGED)
        for harmless in ('/* _Pragma("x") #embed */ static const char *s = "_Pragma asm";',
                         "#define EMBEDDED 1\nstatic int my_Pragma = 0, asmx = 1;",
                         "#pragma GCC diagnostic push"):
            with self.subTest(harmless=harmless):
                self.write("helpers.c", harmless + "\n")
                self.assertEqual([p for p in self.problems() if "helpers.c" in p], [])

    def test_include_does_not_invent_a_missing_face_dependency(self):
        self.write(guard.SHARED[1], SHARED_H + '#include <lakehouse_fdw.h>\n')
        (self.lake / "lakehouse_fdw.h").unlink()
        self.assertEqual(self.problems(), [])

    def test_include_checks_each_component_of_a_symlink_path(self):
        (self.lake / "stock").mkdir()
        (self.lake / "alias").symlink_to("stock", target_is_directory=True)
        (self.lake / "broken.h").symlink_to("not-present.h")
        self.assert_flagged("broken.h: top-level lakehouse source is a symlink")
        self.append(guard.SHARED[0], '#include "alias/../lakehouse.h"\n')
        self.assert_flagged("includes alias/../lakehouse.h, which is not one")

    def test_include_does_not_treat_the_checkout_path_as_an_include_alias(self):
        alternate = self.root / "alternate"
        alternate.mkdir()
        (alternate / "src").symlink_to(self.root / "src", target_is_directory=True)
        self.append("managed_scan.c", '\n#include "lakehouse.h"\n')
        self.assertEqual(guard.check(alternate), [])

    def test_build_inputs_cannot_be_symlinked(self):
        (self.lake / "sub").mkdir()
        self.write("sub/analyze_impl.c", "static double x = cpu_tuple_cost;\n")
        (self.lake / "fdw_analyze.c").symlink_to("sub/analyze_impl.c")
        self.assert_flagged("fdw_analyze.c: top-level lakehouse source is a symlink")

    def test_ancestor_include_checks_symlinks_before_lexical_normalization(self):
        (self.lake / "stock" / "deep").mkdir(parents=True)
        (self.lake / "alias").symlink_to("stock/deep", target_is_directory=True)
        self.append(guard.SHARED[1], "#include <../lakehouse/alias/../../lakehouse_fdw.h>\n")
        self.assert_flagged("includes ../lakehouse/alias/../../lakehouse_fdw.h, which is not one")

    def test_core_include_root_takes_precedence_over_ancestor_guess(self):
        core_header = self.root / "src/include/access/lakehouse/lakehouse_fdw.h"
        core_header.parent.mkdir(parents=True)
        core_header.write_text("/* unrelated header in a real include root */\n")
        self.append(guard.SHARED[1], '#include <access/lakehouse/lakehouse_fdw.h>\n')
        self.assertEqual(self.problems(), [])
        self.append(guard.SHARED[1], '#include <../backend/access/lakehouse/lakehouse_fdw.h>\n')
        self.assert_flagged("includes face header lakehouse_fdw.h")

    def test_ordinary_tokens_do_not_start_preprocessor_header_operands(self):
        self.assertIn("cpu_tuple_cost", guard.code_only('"literal" #include <cpu_tuple_cost.h>'))
        self.assertIn("__has_include(<cpu_tuple_cost.h>)",
                      guard.code_only('#define TEXT __has_include(<cpu_tuple_cost.h>)'))
        self.assertIn("__has_include(<cpu_tuple_cost.h>)", guard.code_only(
            '#if 1\nDISCARD(__has_include(<cpu_tuple_cost.h>))\n#endif\n'))

    def test_model_declaration_helpers_preserve_token_boundaries(self):
        self.assertEqual(guard.without_decl_attributes('[[deprecated]] extern int count;'),
                         '  extern int count;')
        declarations, _ = guard.strip_braces('int pair[] = {1, 2}, other;')
        self.assertEqual(declarations, ['int pair[] =  , other'])

    def test_core_include_root_cannot_route_through_an_unread_relay(self):
        (self.root / "src/include").mkdir()
        other = self.lake.parent / "other"
        other.mkdir()
        (other / "relay.h").write_text('#include "../lakehouse/lakehouse_fdw.h"\n')
        (self.lake / "alias").symlink_to("../other", target_is_directory=True)
        self.append(guard.SHARED[1], '#include <../backend/access/lakehouse/alias/relay.h>\n')
        self.assert_flagged("includes ../backend/access/lakehouse/alias/relay.h, which is not one")

    def test_utf8_signature_before_a_directive_is_not_a_token(self):
        self.write(guard.SHARED[1], '\ufeff#include "lakehouse_fdw.h"\nextern int model_option;\n')
        self.write("managed_scan.c", '\ufeff#define model_option replacement\n' + MANAGED)
        self.assert_flagged("includes face header lakehouse_fdw.h",
                            "managed_scan.c:1: a macro is named like the model's model_option")

    def test_include_next_reads_literal_operands_but_not_macros(self):
        self.append(guard.SHARED[1], '#include "relay.h"\n')
        self.write("relay.h", '#include_next <cpu_tuple_cost.h>\n')
        self.assertEqual(self.problems(), [])
        self.append("relay.h", '#include_next "lakehouse_fdw.h"\n')
        self.assertEqual(self.problems(), [])
        self.append("relay.h", '#define NEXT "harmless.h"\n#include_next NEXT\n')
        self.assert_flagged("relay.h:4: includes something other than a quoted or bracketed header name")

    def test_include_probes_keep_header_operands_out_of_c_tokens(self):
        self.write("cpu_tuple_cost.h", "/* harmless */\n")
        self.append("managed_scan.c", "\n#if __has_include(<cpu_tuple_cost.h>)\n#endif\n")
        self.assertEqual(self.problems(), [])
        self.append(guard.SHARED[1], '#if __has_include(<absent/*pool/header.h>)\n#endif\n'
                    '#include "lakehouse_fdw.h"\n/* ordinary comment */\n')
        self.assertEqual(self.problems(), ["read_planning.h: includes face header lakehouse_fdw.h"])

    def test_directive_whitespace_and_token_paste_digraph(self):
        self.append(guard.SHARED[1], '#define PICK "lakehouse_fdw.h"\n#\finclude PICK\n'
                    'extern int model_hook;\n')
        self.append("managed_scan.c", "\n#\vdefine model_hook replacement\n"
                    "#define JOIN(x, y) x %:%: y\n")
        self.assert_flagged("includes something other than a quoted or bracketed header name",
                            "a macro is named like the model's model_hook", "a macro pastes tokens")

    def test_literal_before_directive_marker_and_import(self):
        self.append(guard.SHARED[1], '\n#define DISCARD(...)\nDISCARD(\n'
                    '    "not a directive" #include "lakehouse_fdw.h"\n)\n')
        self.assertEqual(self.problems(), [])
        self.append(guard.SHARED[1], '#import "lakehouse_fdw.h"\n')
        self.assert_flagged("includes face header lakehouse_fdw.h")

    def test_increment_of_an_array_element_only_reads_its_index(self):
        self.append("managed_scan.c", "\nstatic void\nupdate(Path *p, int *bins)\n{\n"
                    "\t++(bins[p->total_cost > 0]);\n}\n")
        self.assertEqual(self.problems(), [])
        self.append("managed_scan.c", "\nstatic void\nupdate_cost(Path *p)\n{\n"
                    "\t++(p->total_cost);\n}\n")
        self.assert_flagged("changes total_cost with '++'")
        self.write("managed_scan.c", MANAGED + "\nstatic void\nupdate(Path *p, int *bins)\n{\n"
                   "\t++(bins[p->total_cost++ > 0]);\n}\n")
        self.assert_flagged("changes total_cost with '++'")
        self.write("managed_scan.c", MANAGED + "\nstatic void\nupdate(Path *paths, Slot *slot)\n{\n"
                   "\t++paths[slot->startup_cost].total_cost;\n}\n")
        self.assert_flagged("changes total_cost with '++'")
        self.write("managed_scan.c", MANAGED + "\nstatic void\nupdate(Path *p, int *bins)\n{\n"
                   "\t++bins[(int) ++p->total_cost];\n}\n")
        self.assert_flagged("changes total_cost with '++'")

    def test_prefix_increment_stops_at_operators_and_accepts_grouped_receivers(self):
        self.append("managed_scan.c", "\nstatic int\nread_cost(Path *path, int n)\n{\n"
                    "\treturn ++n - path->total_cost;\n}\n")
        self.assertEqual(self.problems(), [])
        self.append("managed_scan.c", "\nstatic void\nchange_cost(Path *path)\n{\n"
                    "\t++(path)->total_cost;\n}\n")
        self.assert_flagged("changes total_cost with '++'")

    def test_control_conditions_are_not_postfix_writes(self):
        self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE +
                   "\tif (path->total_cost)\n\t\t++count;\n"
                   "\tif (rel->pages)\n\t\t++count;\n"
                   "\tif (interesting(cost))\n\t\t++count;\n"))
        self.assertEqual(self.problems(), [])

    def test_leading_universal_character_name_does_not_crash_macro_reader(self):
        self.write("helpers.c", "#define \\u03b1 1\n")
        self.assert_flagged("helpers.c:1: a name written with a universal character name")

    def test_model_tags_keep_member_types_and_include_order(self):
        self.write("support.h", "struct Outside;\nstruct FirstHere;\n")
        self.write("earlier.h", "struct Outside;\n")
        self.append(guard.SHARED[1], '#include "earlier.h"\n'
                    'extern struct Outside *outside;\nextern struct FirstHere *first;\n'
                    'typedef struct Owner { struct MemberTag *item; } Owner;\n'
                    '#include "support.h"\n')
        self.assertEqual(guard._model_names(self.root), {
            "outside", "FirstHere", "first", "Owner", "MemberTag",
        })

    def test_model_tags_only_import_through_supported_literal_paths(self):
        self.write("left.h", '#include "common.h"\n')
        self.write("right.h", '#include "common.h"\n')
        self.write("common.h", 'struct ViaBoth;\nstruct Defined;\n')
        self.write("next.h", 'struct NextTag;\n')
        (self.lake.parent / "outside.h").write_text('struct OutsideTag;\n')
        self.append(guard.SHARED[1], '#include "left.h"\n#include "right.h"\n'
                    '#include_next "next.h"\n#include UNRESOLVED\n#include "../outside.h"\n'
                    'extern struct ViaBoth *both;\nextern struct NextTag *next;\n'
                    'extern struct OutsideTag *outside;\nstruct Defined { int a; } defined;\n')
        read_text = Path.read_text
        opened = []

        def observed(path, *args, **kwargs):
            opened.append(path.name)
            return read_text(path, *args, **kwargs)

        with mock.patch.object(Path, "read_text", observed):
            self.assertEqual(guard._model_names(self.root), {
                "both", "NextTag", "next", "OutsideTag", "outside", "Defined", "defined",
            })
        self.assertEqual(opened.count("common.h"), 1)
        self.assertNotIn("outside.h", opened)

    def test_include_edges_do_not_guess_the_checkout_parent(self):
        prefix = f"{self.root.name}/{guard.LAKE}/lakehouse_fdw.h"
        self.append(guard.SHARED[1], f"#if __has_include(<{prefix}>)\n#include <{prefix}>\n#endif\n")
        self.assertEqual(self.problems(), [])

    def test_cli_root_symlink_and_parent_component_keep_the_real_tree(self):
        alt = self.root / "alt"
        child = self.root / "child"
        alt.mkdir()
        child.mkdir()
        (alt / "link").symlink_to(child, target_is_directory=True)
        self.append(guard.SHARED[1], '#include "lakehouse_fdw.h"\n')
        self.assertEqual(guard.check(alt / "link" / ".."), ["read_planning.h: includes face header lakehouse_fdw.h"])

    def test_tag_import_does_not_normalize_an_invalid_literal_operand(self):
        self.write("tags.h", "struct ModelState;\n")
        self.append(guard.SHARED[1], '#if __has_include("tags.h/")\n#include "tags.h/"\n#endif\n'
                    'extern struct ModelState *model_state;\n')
        self.assertIn("ModelState", guard._model_names(self.root))

    def test_type_operands_preserve_nested_model_names_and_imports(self):
        types = ('extern _Atomic(struct Outer { struct Inner *item; enum { ATOMIC_MODE = 1 } mode; } *) model_atomic;\n'
                 'extern __typeof__(struct ModelTag *) typed;\n')
        self.append(guard.SHARED[1], types)
        self.assertEqual(guard._model_names(self.root),
                         {'Outer', 'Inner', 'ATOMIC_MODE', 'model_atomic', 'ModelTag', 'typed'})
        self.write('tags.h', types)
        self.write(guard.SHARED[1], SHARED_H + '#include "tags.h"\nextern struct Inner *obj;\n'
                   'extern struct ModelTag *obj2;\n')
        self.assertEqual(guard._model_names(self.root), {'obj', 'obj2'})

    def test_grouped_bound_with_typedef_and_combining_marks(self):
        self.append(guard.SHARED[1], 'typedef int Span; extern Span (spans[sizeof(struct SpanBound *)]);\n'
                    'extern struct Model_q\u0301tag *obj; enum { Model_q\u0301enum = 1 };\n')
        self.append(guard.SHARED[1], 'extern void probe(Span [sizeof(struct PrototypeOnly *)]);\n')
        self.assertEqual(guard._model_names(self.root),
                         {'Span', 'spans', 'SpanBound', 'Model_q\u0301tag', 'obj', 'Model_q\u0301enum', 'probe'})

    def test_whitespace_continuations_preserve_include_offsets_and_line_comments(self):
        for gap in (' ', '\t  '):
            continuation = chr(92) + gap + '\n'
            self.write(guard.SHARED[1], SHARED_H + '#inc' + continuation + 'lude "lakehouse_fdw.h"\n')
            self.assert_flagged('includes face header lakehouse_fdw.h')
            self.write(guard.SHARED[1], SHARED_H + '// comment' + continuation + '#include "lakehouse_fdw.h"\n')
            self.assertEqual(self.problems(), [])

    def test_missing_nested_link_does_not_shadow_core_header(self):
        core = self.root / 'src/include/probe'
        core.mkdir(parents=True)
        (core / 'support.h').write_text('/* unrelated */\n')
        (self.lake / 'probe').mkdir()
        (self.lake / 'probe/support.h').symlink_to('missing.h')
        self.append(guard.SHARED[1], '#include "probe/support.h"\n')
        self.assertEqual(self.problems(), [])

    def test_typeof_cannot_alias_the_model_type(self):
        self.append('managed_scan.c', '\nvoid make(void) { typedef __typeof__(LakehouseReadCost) CostAlias; '
                    'CostAlias fabricated = {0.0, 123.0}; }\n')
        self.assert_flagged('may not alias the LakehouseReadCost type')

    def test_atomic_tag_declaration_is_not_erased(self):
        self.write(guard.SHARED[1], SHARED_H + 'extern _Atomic(struct ModelState *) model_state;\n')
        self.assertEqual(guard._model_names(self.root), {"ModelState", "model_state"})
        self.write("tags.h", 'extern _Atomic(struct ModelState *) tag_value;\n')
        self.write(guard.SHARED[1], SHARED_H + '#include "tags.h"\nextern struct ModelState *model_state;\n')
        self.assertEqual(guard._model_names(self.root), {"model_state"})

    def test_array_bound_tags_and_unicode_tags_keep_their_names(self):
        self.write("tags.h", "extern int support_extent[sizeof(struct SupportOpaque *)];\n")
        self.append(guard.SHARED[1], '#include "tags.h"\n'
                    'extern int extent[sizeof(struct ModelOpaque *)];\n'
                    'extern int test(struct PrototypeOnly *value);\n'
                    'extern struct SupportOpaque *support;\nstruct ΔModel { int a; } object;\n')
        self.assertEqual(guard._model_names(self.root), {
            "ModelOpaque", "extent", "support", "test", "ΔModel", "object",
        })

    def test_tag_lookup_does_not_fallback_after_an_existing_out_of_scope_file(self):
        root = self.root / "src"
        for directory in (root / "include/support", root / "access/lakehouse"):
            directory.mkdir(parents=True)
        (root / "include/support/model-entry.h").write_text('#include "../../access/lakehouse/tags.h"\n')
        (root / "access/lakehouse/tags.h").write_text("/* no declaration */\n")
        self.write("tags.h", "struct ModelTag;\n")
        self.append(guard.SHARED[1], '#include <support/model-entry.h>\nextern struct ModelTag *model_state;\n')
        self.assertIn("ModelTag", guard._model_names(self.root))

    def test_macro_paste_digraph_is_not_split_by_adjacent_bracket(self):
        self.write("helpers.c", "#define ARROW(x) x %:%:>\n")
        self.assert_flagged("a macro pastes tokens")

    def test_required_call_is_not_satisfied_by_its_prototype(self):
        original = "(void) lakehouse_read_size(root, rel, &managed_sizer, rte);"
        for attribute in ("", "__attribute__((warn_unused_result)) "):
            with self.subTest(attribute=attribute):
                self.write("managed_scan.c", MANAGED.replace(original,
                    f"extern bool {attribute}lakehouse_read_size(PlannerInfo *, "
                    "RelOptInfo *, const LakehouseReadSizer *, void *);"))
                self.assert_flagged("lakehouse_managed_rel_size does not call lakehouse_read_size")
        self.write("managed_scan.c", MANAGED.replace(original,
            "extern bool (lakehouse_read_size(PlannerInfo *, RelOptInfo *, const LakehouseReadSizer *, void *));"))
        self.assert_flagged("lakehouse_managed_rel_size does not call lakehouse_read_size")
        self.write("managed_scan.c", MANAGED.replace(original,
            "extern bool size_probe(void), lakehouse_read_size(PlannerInfo *, RelOptInfo *, "
            "const LakehouseReadSizer *, void *);"))
        self.assert_flagged("lakehouse_managed_rel_size does not call lakehouse_read_size")
        self.write("managed_scan.c", MANAGED.replace(original, original.replace("(void)", "__extension__")))
        self.assertEqual(self.problems(), [])

    def test_loop_shadow_spans_its_whole_unbraced_body_and_no_further(self):
        original = "(void) lakehouse_read_size(root, rel, &managed_sizer, rte);"
        fallback = ("static bool fallback(PlannerInfo *r, RelOptInfo *l, const LakehouseReadSizer *s, "
                    "void *v) { return false; }\nvoid\nlakehouse_managed_rel_size")
        loop = ("for (bool (*lakehouse_read_size)(PlannerInfo *, RelOptInfo *, "
                "const LakehouseReadSizer *, void *) = fallback; rte; rte = NULL)\n\t")
        shadowed = MANAGED.replace("void\nlakehouse_managed_rel_size", fallback)
        for body in (f"do {original} while (0);", f"while (rel) {original}",
                     f"switch (1) case 1: {original}", f"if (rel) (void) 0; else if (!rel) {original}"):
            with self.subTest(body=body):
                self.write("managed_scan.c", shadowed.replace(original, loop + body))
                self.assert_flagged("lakehouse_managed_rel_size does not call lakehouse_read_size")
        for body in ("do (void) 0; while (0);", "if (rel) (void) 0; else (void) 1;"):
            with self.subTest(after=body):
                self.write("managed_scan.c", shadowed.replace(original, loop + body + "\n\t" + original))
                self.assertEqual(self.problems(), [])

    def test_only_real_roots_resolve_includes_and_core_relays_cannot_escape(self):
        (self.root / 'src/include').mkdir()
        self.append(guard.SHARED[1], '#if __has_include("lakehouse/lakehouse_fdw.h")\n'
                    '#include "lakehouse/lakehouse_fdw.h"\n#endif\n')
        self.assertEqual(self.problems(), [])
        (self.lake.parent / 'read_probe.h').write_text('#include "lakehouse/lakehouse_fdw.h"\n')
        self.append(guard.SHARED[1], '#include <../backend/access/read_probe.h>\n')
        self.assert_flagged('includes ../backend/access/read_probe.h, which is not one')

    def test_ungroup_only_complete_model_calls(self):
        name = 'lakehouse_read_cost'
        for source in (name, f'({name})', f'(q\u0301{name})(0, 0)', f'({name}\u0301)(0, 0)'):
            self.assertEqual(guard.ungroup_model_calls(source), source)
        self.assertEqual(guard.ungroup_model_calls(f'({name} ) (0, 0)'), f' {name}   (0, 0)')

    def test_d6cf49b_restorations_keep_their_precise_boundaries(self):
        # Prototype-scope tags stay out; a call through (*(&fn)) is not a type.
        for extent, owned in (('sizeof(int (*)(struct Fresh *))', False),
                              ('sizeof((int (*)(struct Fresh *))0)', False),
                              ('sizeof((*(&fn))((struct Fresh *)0))', True)):
            with self.subTest(extent=extent):
                self.write(guard.SHARED[1], f'extern int (*fn)(void *);\nextern char extent[{extent}];\n')
                self.assertEqual('Fresh' in guard._model_names(self.root), owned)
        # GNU inline spellings are specifiers, not the declared name.
        self.write(guard.SHARED[1], 'static __inline__ int (ReviewTag)(void) { return 0; }\n'
                   'static __inline int (lakehouse_g)(void) { return 0; }\n')
        names = guard._model_names(self.root)
        self.assertTrue({'ReviewTag', 'lakehouse_g'} <= names)
        self.assertFalse({'__inline__', '__inline'} & names)
        # A fragment at file scope still declares its tag there.
        self.write(guard.SHARED[1], '#include "helper.h"\nextern struct ProbeTag *model_hook;\n')
        self.write('helper.h', 'extern int x;\n#include "param.h"\n y;\n')
        self.write('param.h', 'struct ProbeTag { int n; } *\n')
        self.write('other.h', '#define ProbeTag replacement\n')
        self.assertEqual([p for p in self.problems() if 'ProbeTag' in p], [])
        # A fragment inside a file-scope _Atomic or _Alignas operand is at file
        # scope; inside a prototype in that operand it is not.
        for helper, owned in (('extern _Atomic(\n#include "param.h"\n) helper_ptr;\n', False),
                              ('extern _Alignas(\n#include "param.h"\n) char helper_bytes;\n', False),
                              ('extern _Atomic(int (*)(\n#include "param.h"\n)) helper_callback;\n', True)):
            with self.subTest(helper=helper):
                self.write('helper.h', helper)
                self.assertEqual(bool([p for p in self.problems() if 'ProbeTag' in p]), owned)
        # An out-of-scope typedef does not turn a later wrapper call into a declaration.
        self.write('managed_scan.c', MANAGED.replace('void\nlakehouse_managed_rel_size',
            'static bool\nwrapper(bool b)\n{\n\treturn b;\n}\nvoid\nlakehouse_managed_rel_size').replace(
            '(void) lakehouse_read_size(root, rel, &managed_sizer, rte);',
            '{ typedef int wrapper; (void) sizeof(wrapper); }\n\t(void) 0;\n'
            '\twrapper (lakehouse_read_size(root, rel, &managed_sizer, rte));'))
        self.assertNotIn('managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size '
                         '(read_planning.c)', self.problems())
        # A typedef in an open block makes a grouped prototype; an expired or
        # shadowed one leaves a wrapper call.
        params = 'PlannerInfo *, RelOptInfo *, const LakehouseReadSizer *, void *'
        real = 'lakehouse_read_size(root, rel, &managed_sizer, rte)'
        nocall = ('managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size '
                  '(read_planning.c)')
        wrap = 'static bool\nwrap(bool b)\n{\n\treturn b;\n}\nvoid\nlakehouse_managed_rel_size'
        for body, refused in (
                (f'typedef bool Ret; Ret (lakehouse_read_size({params}));', True),
                (f'typedef bool Ret; {{ Ret (lakehouse_read_size({params})); }}', True),
                (f'{{ typedef int wrap; (void) sizeof(wrap); }}\n\t(void) 0;\n\twrap ({real});', False),
                (f'typedef int W; (void) sizeof(W); {{ bool (*W)(bool) = wrap; W ({real}); }}', False),
                (f'typedef int W; (void) sizeof(W); {{ bool W = 0; (void) W; }} {{ W ({real}); }}', True)):
            with self.subTest(body=body):
                self.write('managed_scan.c', MANAGED.replace('void\nlakehouse_managed_rel_size', wrap).replace(
                    '(void) lakehouse_read_size(root, rel, &managed_sizer, rte);', body))
                self.assertEqual(nocall in self.problems(), refused)
        # Wrapper calls with a space are still calls.
        original = '(void) lakehouse_read_size(root, rel, &managed_sizer, rte);'
        for wrapper in ('wrapper (', 'Assert ('):
            with self.subTest(wrapper=wrapper):
                self.write('managed_scan.c', MANAGED.replace(original, wrapper + original[7:-1] + ');'))
                self.assertNotIn('managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size '
                                 '(read_planning.c)', self.problems())

    def test_gnu_dollar_identifier_is_one_model_name(self):
        self.append(guard.SHARED[1], 'extern int Model$State;\n')
        self.write('other.h', '#define Model$State replacement\n')
        self.assert_flagged("a macro is named like the model's Model$State")

    def test_nested_index_does_not_hide_shape_assignment(self):
        for index in ('i[0]', 'i[i[i[0]]]'):
            self.write('managed_scan.c', MANAGED + '\nvoid\nprobe(LakehousePartialShape *s, int *i)\n{\n'
                       f'\ts[{index}].workers = 3;\n}}\n')
            self.assert_flagged(f"writes the partial shape s ('s[{index}].workers =')")

    def test_indexed_shape_is_a_pointee_for_postfix_and_assignment(self):
        for statement in ('p[0].workers++;', 'p[0].workers = 3;', 'p[0] = *other;'):
            self.write('managed_scan.c', MANAGED + '\nstatic void\nprobe(LakehousePartialShape *p, '
                       'LakehousePartialShape *other)\n{\n\t' + statement + '\n}\n')
            self.assert_flagged('writes the partial shape p')

    def test_pointer_shadow_ends_at_its_enclosing_block_not_an_earlier_block(self):
        shadow = 'bool (*const size)(int) = other; size(1);'
        self.assertFalse(guard.has_call('{ if (ready) { work(); } ' + shadow + ' }', 'size'))
        self.assertTrue(guard.has_call('{ { ' + shadow + ' } size(1); }', 'size'))
        self.assertTrue(guard.has_call('{ (*size)(1); size(2); }', 'size'))

    def test_compound_literal_in_bound_does_not_split_a_prototype(self):
        self.assertFalse(guard.has_call('extern bool sizes[sizeof((int[]){0})], size(int);', 'size'))
        self.assertTrue(guard.has_call('int sizes[] = {0}, value = size(root);', 'size'))
        self.assertFalse(guard.has_call('probe(); extern bool size(int);', 'size'))

    def test_typeof_literal_and_implicit_static_initialization_are_fabrications(self):
        self.append('managed_scan.c', '\nvoid make(void) { typedef __typeof__((LakehouseReadCost){0, 1}) Alias; '
                    'Alias fabricated = {0, 1}; }\n')
        self.assert_flagged('builds a LakehouseReadCost by hand')
        self.write('managed_scan.c', MANAGED.replace(MADE, '\tstatic LakehouseReadCost cost;\n'
                   '\t(void) lakehouse_read_cost(rel->rows, rel->pages);\n'))
        self.assert_flagged('static storage')

    def test_annotation_and_indirect_call_keep_file_scope_names(self):
        self.append(guard.SHARED[1], 'static int option PG_USED_FOR_ASSERTS_ONLY = 1;\n'
                    'extern int (*probe_fn)(unsigned long);\n'
                    'extern char extent[sizeof((*probe_fn)(sizeof(struct ProbeTag *)))];\n'
                    'extern int nested[sizeof(void (*[sizeof(struct Width *)])(struct Local *))];\n')
        self.assertEqual(guard._model_names(self.root), {'option', 'probe_fn', 'extent', 'ProbeTag', 'Width', 'nested'})

    def test_recursive_tag_includes_terminate_with_unresolved_name(self):
        self.write('left.h', '#include "right.h"\n')
        self.write('right.h', '#include "left.h"\n')
        self.append(guard.SHARED[1], '#include "left.h"\nextern struct Unresolved *obj;\n')
        isfile = os.path.isfile
        def bounded(path):
            self.assertLess(probe.call_count, 30)
            return isfile(path)
        with mock.patch.object(os.path, 'isfile', side_effect=bounded) as probe:
            self.assertEqual(guard._model_names(self.root), {'Unresolved', 'obj'})

    def test_core_path_can_pass_through_lakehouse_and_return_to_core(self):
        core = self.root / 'src/include'
        core.mkdir()
        (core / 'safe.h').write_text('/* core */\n')
        (core / 'bridge').symlink_to('../backend/access/lakehouse/../../../include', target_is_directory=True)
        self.append(guard.SHARED[1], '#include <bridge/safe.h>\n')
        self.assert_flagged('includes bridge/safe.h, which is not one')

    def test_stock_reaches_included_sources_outside_manifest(self):
        core = self.root / 'src/include'
        core.mkdir()
        (core / 'lakehouse_fdw.h').write_text('/* unrelated */\n')
        (self.lake / 'stock').mkdir()
        self.write('stock/SHARED_SOURCES', 'read_planning.c\n')
        self.append(guard.SHARED[0], '#include "relay.c"\n')
        self.write('relay.c', '#include <lakehouse_fdw.h>\n')
        self.assert_flagged('includes face header lakehouse_fdw.h through read_planning.c -> relay.c')

    def test_type_operands_keep_the_declared_object_and_alignment_tag(self):
        self.write('types.h', 'struct Imported;\n')
        self.append(guard.SHARED[1], '#include "types.h"\nextern __typeof__(struct Imported *[2]) slots;\n'
                    'extern _Alignas(struct Alignment *) int aligned;\n')
        self.assertEqual(guard._model_names(self.root), {'slots', 'Alignment', 'aligned'})
        self.write('types.h', 'extern _Alignas(struct Alignment *) int other;\n')
        self.write(guard.SHARED[1], SHARED_H + '#include "types.h"\nextern struct Alignment *obj;\n')
        self.assertEqual(guard._model_names(self.root), {'obj'})

    def test_block_include_does_not_import_a_file_scope_tag(self):
        self.write('types.h', 'struct LocalTag;\n')
        self.append(guard.SHARED[1], 'static inline void helper(void) {\n#include "types.h"\n}\n'
                    'extern struct LocalTag *obj;\n')
        self.assertIn('LocalTag', guard._model_names(self.root))

    def test_directive_is_not_an_expression_before_a_write(self):
        self.append('managed_scan.c', '\nvoid bump(Path *p) {\n#if 1\n(p->total_cost)++;\n#endif\n}\n')
        self.assert_flagged("changes total_cost with '++'")
        self.edit('managed_scan.c', '(p->total_cost)++;', '++(*p).total_cost;')
        self.assert_flagged("changes total_cost with '++'")

    def test_cost_arguments_and_unnamed_array_parameters_are_not_writes_or_objects(self):
        self.write('lakehouse.h', 'extern void publish(LakehouseReadCost *cost, int [4]);\n')
        self.append('managed_scan.c', '\nstatic void\ncount(LakehouseReadCost cost)\n{\n'
                    '\t*counter_for(cost) = 1;\n}\n')
        self.assertEqual(self.problems(), [])

    def test_stock_include_search_respects_shared_source_manifest(self):
        core = self.root / 'src/include/review'
        core.mkdir(parents=True)
        (core / 'namesake.h').write_text('/* core */\n')
        (self.lake / 'stock').mkdir()
        (self.lake / 'review').mkdir()
        self.write('stock/SHARED_SOURCES', 'fdw_plan.c\nread_planning.c\n')
        self.write('review/namesake.h', '/* nested */\n')
        operand = '\n#include <review/namesake.h>\n'
        self.append('managed_scan.c', operand)
        self.assertEqual(self.problems(), [])
        self.append('fdw_plan.c', operand)
        self.assert_flagged('fdw_plan.c:', 'includes review/namesake.h, which is not one')

    def test_typeof_local_tags_and_initializer_enumerators(self):
        helper = 'static inline void probe(void) { (void)sizeof(__typeof__(sizeof(struct LocalTag *))); }\n'
        self.append(guard.SHARED[1], helper + 'static const int limits[] = {sizeof(enum { LIMIT = 7 })};\n')
        self.assertEqual(guard._model_names(self.root), {'probe', 'limits', 'LIMIT'})
        self.write('helper.h', helper)
        self.write(guard.SHARED[1], SHARED_H + '#include "helper.h"\nextern struct LocalTag *tag;\n')
        self.assertIn('LocalTag', guard._model_names(self.root))

    def test_parenthesized_later_model_value_is_still_a_value(self):
        self.append('managed_scan.c', '\nvoid make(void) { LakehouseReadCost *view = NULL, (invented) = {0, 1}; }\n')
        self.assert_flagged('declares more than one')

    def test_grouped_slot_assignment_and_distinct_macro_identifier(self):
        self.append('managed_scan.c', '\nvoid set(Path *p) { (*slot_for(p->total_cost)) = 1; }\n')
        self.write('different.h', 'typedef int LakehouseReadCost\u0332;\n#define STORAGE_TYPE LakehouseReadCost\u0332\n')
        self.assertEqual(self.problems(), [])
        self.append('managed_scan.c', '\nvoid change(Path *p) { (p->total_cost) = 1; }\n')
        self.assert_flagged('sets total_cost')

    def test_fork_import_does_not_hide_stock_tag(self):
        core = self.root / 'src/include'
        core.mkdir()
        (core / 'tag_support.h').write_text('struct ModelHandle;\n')
        self.append(guard.SHARED[1], '#include <tag_support.h>\nextern struct ModelHandle *handle;\n')
        self.assertIn('ModelHandle', guard._model_names(self.root))
        self.write('tag_support.h', '/* stock */\n')
        self.assertIn('ModelHandle', guard._model_names(self.root))

    def test_bit_fields_typeof_and_nested_prototype_scope(self):
        self.append(guard.SHARED[1], 'struct Container { unsigned flag : (sizeof(struct ModelWidth *) > 0); };\n'
                    'extern __typeof__(sizeof(struct WidthTag *)) width;\n'
                    'extern int extent[sizeof(void (*[sizeof(void (*)(struct PrototypeOnly *))])(void))];\n')
        self.assertEqual(guard._model_names(self.root), {'Container', 'ModelWidth', 'WidthTag', 'width', 'extent'})

    def test_extension_declarations_and_comma_expressions(self):
        self.assertFalse(guard.has_call('__extension__ extern bool size(int);', 'size'))
        self.assertTrue(guard.has_call('sizeof (int), size(root);', 'size'))
        self.assertTrue(guard.has_call('int x = 1, y = size(root);', 'size'))

    def test_enum_names_can_be_read_without_tracking_imports(self):
        _, names = guard.strip_braces('enum Mode { ACTIVE = 1, IDLE };')
        self.assertEqual(names, {'Mode', 'ACTIVE', 'IDLE'})

    def test_mixed_cost_declarations_and_packed_members(self):
        self.append('managed_scan.c', '\nvoid make(void) { LakehouseReadCost *other, fake = {0, 1}; '
                    'struct __attribute__((packed)) Holder { LakehouseReadCost value; } holder = {{0, 1}}; }\n')
        self.assert_flagged('declares more than one', 'may not embed a LakehouseReadCost')

    def test_extension_write_and_shape_pointer_read(self):
        self.append('managed_scan.c', '\nstatic int\nprobe(LakehousePartialShape *shapes)\n{\n'
                    '\tstatic double cpu_tuple_cost\u0332;\n\treturn (++(shapes))->workers;\n}\n')
        self.assertEqual(self.problems(), [])
        self.append('managed_scan.c', '\nstatic void\nchange(LakehousePartialShape *shapes)\n{\n'
                    '\t++(shapes)->workers;\n}\n')
        self.assert_flagged('writes the partial shape shapes')
        self.append('managed_scan.c', '\nvoid increment(Path *p) { __extension__ (p->total_cost)++; }\n')
        self.assert_flagged("changes total_cost with '++'")

    def test_enumerator_expressions_declare_tags_and_nested_enumerators(self):
        declaration = 'enum ModelMode { MODEL_MODE = sizeof(struct ModeExtent *) + sizeof(enum { MODEL_UNIT = 1 }) };\n'
        self.append(guard.SHARED[1], declaration)
        self.assertEqual(guard._model_names(self.root), {'ModelMode', 'MODEL_MODE', 'ModeExtent', 'MODEL_UNIT'})
        self.write('tags.h', declaration)
        self.write(guard.SHARED[1], SHARED_H + '#include "tags.h"\nextern struct ModeExtent *obj;\n')
        self.assertEqual(guard._model_names(self.root), {'obj'})

    def test_typeof_initializer_and_generic_lvalue_are_not_calls(self):
        self.append('managed_scan.c', '\nvoid make(Path *path) { __typeof__(LakehouseReadCost) value = {0, 99}; '
                    '_Generic(0, default: path->total_cost)++; }\n')
        self.assert_flagged('builds a LakehouseReadCost by hand', "changes total_cost with '++'")

    def test_header_probe_cannot_start_after_an_identifier_mark(self):
        code = guard.code_only('#if q\u0301__has_include(<cpu_tuple_cost.h>)\n#endif\n')
        self.assertIn('cpu_tuple_cost', code)

    def test_include_search_preserves_angle_precedence(self):
        core = self.root / "src/include"
        core.mkdir()
        local = str(self.lake / 'lakehouse_fdw.h')
        for header in ('lakehouse_fdw.h', local):
            for quoted in (True, False):
                self.assertEqual(list(guard.include_candidates(self.lake, self.root, header, quoted)), [local])
        (core / "lakehouse_fdw.h").write_text("/* no face dependency */\n")
        self.write(guard.SHARED[1], SHARED_H + '#include <lakehouse_fdw.h>\n')
        # Fork Meson sees the core namesake, but stock PGXS still sees the face.
        self.assertEqual(list(guard.include_candidates(self.lake, self.root, 'lakehouse_fdw.h', False)), [])
        self.assert_flagged('includes face header lakehouse_fdw.h')
        self.write(guard.SHARED[1], SHARED_H + '#include "lakehouse_fdw.h"\n')
        self.assert_flagged("includes face header lakehouse_fdw.h")
        self.write("probe_relay.h", "/* harmless */\n")
        (core / "probe_relay.h").symlink_to(self.lake / "lakehouse_fdw.h")
        self.write(guard.SHARED[1], SHARED_H + '#include <probe_relay.h>\n')
        self.assert_flagged("includes probe_relay.h, which is not one")

    def test_attributes_do_not_hide_a_fabricated_cost(self):
        for attribute in ("pg_attribute_unused()", "__attribute__((unused))"):
            self.write("managed_scan.c", MANAGED.replace(
                "LakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);",
                f"LakehouseReadCost cost {attribute} = {{0.0, 1.0}};\n"
                "\t(void) lakehouse_read_cost(rel->rows, rel->pages);"))
            self.assert_flagged("builds a LakehouseReadCost by hand")

    def test_model_cost_type_spelling_inside_an_identifier_is_not_a_type(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for type_name in ('q\u0301LakehouseReadCost', 'q$LakehouseReadCost',
                              'q\u20ddLakehouseReadCost', 'q\u00a8LakehouseReadCost',
                              'q\U0001f600LakehouseReadCost'):
                with self.subTest(face=face, type_name=type_name):
                    self.write(face, source + f'\ntypedef int {type_name};\nvoid\nprobe(void)\n'
                               f'{{\n {type_name} value = {{0}};\n}}\n')
                    problems = self.problems()
                    self.write(face, source)
                    self.assertEqual(problems, [])
        self.append('managed_scan.c', '\nvoid\nprobe(void)\n{\n LakehouseReadCost value = {0};\n}\n')
        self.assert_flagged('builds a LakehouseReadCost by hand', "probe: writes value ('value =')")

    def test_macro_type_boundary_uses_c_continuations(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            self.write(face, source + '\n#define LOOKALIKE q\u20ddLakehouseReadCost\n')
            self.assertEqual(self.problems(), [])
            for replacement in ('struct LakehouseReadCost', 'q\u20ddstruct LakehouseReadCost'):
                with self.subTest(face=face, replacement=replacement):
                    self.write(face, source + f'\n#define MODEL_TYPE_ALIAS(q\u20ddstruct) {replacement}\n')
                    self.assert_flagged('a macro names the LakehouseReadCost type')
                    self.write(face, source)
            self.write(face, source)

    def test_model_cost_lookalike_does_not_prove_a_price_source(self):
        for type_name in ('q\u0301LakehouseReadCost', 'q\u20ddLakehouseReadCost'):
            for params, declaration in ((f', {type_name} value', ''),
                                        ('', f' {type_name} value = {{0}};\n')):
                with self.subTest(parameter=bool(params), type_name=type_name):
                    self.write('managed_scan.c', MANAGED + f'\ntypedef struct {{ double total_cost; }} {type_name};\n'
                               f'void\nprobe(Path *p{params})\n{{\n{declaration} p->total_cost = value.total_cost;\n}}\n')
                    self.assert_flagged('value is no LakehouseReadCost this function takes from the model')

    def test_combining_characters_remain_in_macro_and_declaration_names(self):
        name = "model_q\u0301_hook"
        self.append(guard.SHARED[1], f"extern int {name};\n")
        self.write("helpers.c", f"#define {name} 1\n#define _hook 2\n")
        self.assert_flagged(f"a macro is named like the model's {name}")
        self.assertFalse(any("model's _hook" in problem for problem in self.problems()))

    def test_imported_tag_does_not_mask_a_model_enumerator(self):
        self.write("tags.h", "struct MODEL_WIDTH;\n")
        self.append(guard.SHARED[1], '#include "tags.h"\n'
                    'extern int extent[sizeof(enum { MODEL_WIDTH = 4 })];\n')
        self.assertIn("MODEL_WIDTH", guard._model_names(self.root))

    def test_model_value_pointer_qualifier_does_not_declare_a_value(self):
        self.write("lakehouse.h", "extern const LakehouseReadCost *model_pointer;\n"
                   "extern LakehouseReadCost const *qualified_pointer;\n")
        self.assertEqual(self.problems(), [])

    def test_tag_imports_keep_the_path_of_the_including_alias(self):
        root = self.root / "src/include"
        (root / "entry").mkdir(parents=True)
        (root / "shared").mkdir()
        (root / "entry/alias.h").symlink_to("../shared/entry.h")
        (root / "shared/entry.h").write_text('#include "tagtypes.h"\n')
        (root / "shared/tagtypes.h").write_text("struct ModelOpaque;\n")
        (root / "entry/tagtypes.h").write_text("/* no declaration here */\n")
        self.append(guard.SHARED[1], '#include <entry/alias.h>\nextern struct ModelOpaque *model_state;\n')
        self.assertIn("ModelOpaque", guard._model_names(self.root))

    def test_expression_tags_exclude_nested_prototype_scope(self):
        self.append(guard.SHARED[1], 'static const int model_width = sizeof(struct ModelSeed *);\n'
                    'extern int extent[sizeof(int) + sizeof(struct LateBound *)\n'
                    '                  + sizeof(void (*)(struct PrototypeOnly *))];\n'
                    'extern int wrapped[sizeof(void ((*))(struct AlsoPrototypeOnly *))];\n'
                    'extern int enum_extent[sizeof(enum { MODEL_WIDTH = 4 })];\n'
                    'extern void (*hooks[sizeof(struct GroupedTag *)])(void);\n'
                    'extern int (extent2[sizeof(struct GroupedArrayTag *)]);\n'
                    '_Static_assert(sizeof(struct AssertTag *) > 0, "nonzero");\n'
                    'extern int deep[sizeof(void (*[sizeof(int)])(struct BoundPrototypeOnly *))];\n')
        self.assertEqual(guard._model_names(self.root), {
            "ModelSeed", "model_width", "extent", "LateBound", "wrapped", "MODEL_WIDTH", "enum_extent",
            "hooks", "GroupedTag", "extent2", "GroupedArrayTag", "AssertTag", "deep",
        })

    def test_incrementing_relation_pointer_does_not_write_its_fields(self):
        self.append("managed_scan.c", "\nstatic BlockNumber\ninspect(RelOptInfo *rel)\n{\n"
                    "\treturn (++rel)->pages;\n}\n")
        self.assertEqual(self.problems(), [])

    def test_imported_tag_lookup_distinguishes_quote_and_angle_headers(self):
        include = self.root / "src/include"
        (include / "support").mkdir(parents=True)
        (include / "tagtypes.h").write_text("/* unrelated */\n")
        (include / "support/tagtypes.h").write_text("struct ModelOpaque;\n")
        entry = include / "support/entry.h"
        self.append(guard.SHARED[1], '#include <support/entry.h>\nextern struct ModelOpaque *object;\n')
        entry.write_text('#include <tagtypes.h>\n')
        self.assertIn("ModelOpaque", guard._model_names(self.root, builds=(False,)))
        entry.write_text('#include "tagtypes.h"\n')
        self.assertNotIn("ModelOpaque", guard._model_names(self.root, builds=(False,)))
        self.assertIn("ModelOpaque", guard._model_names(self.root))

    def test_prefix_scan_distinguishes_incremented_receiver_from_member(self):
        self.append("managed_scan.c", "\nstatic Cost\nread(Path *p)\n{\n"
                    "\treturn (++p)->total_cost;\n}\n")
        self.assertEqual(self.problems(), [])
        for code in ("++(*p).total_cost;", "++p<:i:>.total_cost;"):
            self.write("managed_scan.c", MANAGED + "\nstatic void\nwrite_cost(Path *p, int i)\n{\n"
                       f"\t{code}\n}}\n")
            self.assert_flagged("changes total_cost with '++'")

    def test_cast_and_postfix_classifier_controls(self):
        self.assertFalse(guard.spells_cast(""))
        self.assertFalse(guard.spells_cast("value"))
        self.assertTrue(guard.spells_cast("unsigned long long"))
        self.assertFalse(guard.spells_cast("const int variable"))
        call = "(*slot_for)(p->total_cost) += 1"
        self.assertTrue(guard.follows_call_or_control(call, call.index("+=")))
        for source in ("if (ready) ++*ptr", "(void) ++*ptr"):
            self.assertFalse(guard.is_postfix_increment(source, source.index("++")))
        source = "(value)++ * p->total_cost"
        self.assertTrue(guard.is_postfix_increment(source, source.index("++")))

    def test_postfix_multiplication_and_void_cast_are_distinct(self):
        self.append("managed_scan.c", "\nstatic Cost\nread(Path *p, int n)\n{\n"
                    "\treturn n++ * p->total_cost;\n}\n")
        self.assertEqual(self.problems(), [])
        self.append("managed_scan.c", "\nstatic void\nwrite_cost(Path *p)\n{\n"
                    "\t(void) (p->total_cost)++;\n}\n")
        self.assert_flagged("changes total_cost with '++'")

    def test_grouped_call_receivers_and_typedef_casts_are_direct_writes(self):
        for code in ("++(read_path)()->total_cost;", "(void) (LocalCost) (p->total_cost)++;"):
            self.write("managed_scan.c", MANAGED + "\nstatic void\nwrite_cost(Path *p)\n{\n"
                       f"\ttypedef double LocalCost;\n\t{code}\n}}\n")
            self.assert_flagged("changes total_cost with '++'")

    def test_an_increment_can_write_a_call_result_but_not_its_arguments(self):
        self.append("managed_scan.c", "\nstatic void\nupdate(Path *p)\n{\n"
                    "\t*counter_for(p->total_cost) += 1;\n}\n")
        self.assertEqual(self.problems(), [])
        self.append("managed_scan.c", "\nstatic void\nupdate_cost(void)\n{\n"
                    "\t++choose_path(get_index())->total_cost;\n}\n")
        self.assert_flagged("changes total_cost with '++'")

    def test_constructing_costs_cannot_hide_behind_qualifiers_or_arrays(self):
        for declaration in ("LakehouseReadCost const fabricated = {1.0, 2.0};",
                            "return ((const LakehouseReadCost){1.0, 2.0}).total_cost;",
                            "LakehouseReadCost fabricated[1] = {{1.0, 2.0}};",
                            "return ((LakehouseReadCost)<%0, 1%>).total_cost;",
                            "return ((struct LakehouseReadCost){0, 1}).total_cost;",
                            "return ((LakehouseReadCost[1]){{0.0, 1.0}})[0].total_cost;"):
            self.write("managed_scan.c", MANAGED + "\nstatic Cost\nfabricate(void)\n{\n"
                       f"\t{declaration}\n}}\n")
            self.assert_flagged("builds a LakehouseReadCost by hand")
        self.append("managed_scan.c", "\nstatic void\narray_cost(void)\n{\n"
                    "\tLakehouseReadCost made_up<:1:>;\n}\n")
        self.assert_flagged("may not declare an array of model values")
        self.write("managed_scan.c", MANAGED)
        self.write("lakehouse.h", "typedef LakehouseReadCost ReadCostAlias;\n")
        self.assertEqual(self.problems(), ["lakehouse.h:1: may not alias the LakehouseReadCost type"])
        self.write("lakehouse.h", "static inline Cost\nheader_cost(RelOptInfo *rel)\n{\n"
                   "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);\n"
                   "\treturn cost.total_cost;\n}\n")
        self.assert_flagged("a header cannot hold a model value")

    def test_parenthesized_partial_shape_member_is_a_write(self):
        self.write("managed_scan.c", MANAGED.replace(
            "\tif (lakehouse_read_partial_shape(rel, &shape))",
            "\t(shape.workers) = 1;\n\tif (lakehouse_read_partial_shape(rel, &shape))"))
        self.assert_flagged("writes the partial shape shape")
        self.write("managed_scan.c", MANAGED.replace("\tif (lakehouse_read_partial_shape",
                   "\t(shape).workers = 1;\n\tif (lakehouse_read_partial_shape"))
        self.assert_flagged("writes the partial shape shape")
        self.write("managed_scan.c", MANAGED.replace("LakehousePartialShape shape;", "LakehousePartialShape volatile shape;")
                   .replace("\tif (lakehouse_read_partial_shape", "\tshape.workers = 1;\n\tif (lakehouse_read_partial_shape"))
        self.assert_flagged("writes the partial shape shape")
        self.write("managed_scan.c", MANAGED.replace("\tif (lakehouse_read_partial_shape",
                   "\tif (shape.workers)\n\t\t++count;\n\tif (lakehouse_read_partial_shape"))
        self.assertEqual(self.problems(), [])
        self.write("managed_scan.c", MANAGED.replace("\tif (lakehouse_read_partial_shape",
                   "\t(shape.workers)++;\n\tif (lakehouse_read_partial_shape"))
        self.assert_flagged("writes the partial shape shape")

    def test_write_detection_keeps_offsets_and_real_postfix_writes(self):
        code = "bins[13];\n++p->total_cost;"
        self.assertEqual(list(guard.cost_writes(code)), [(code.index("++"), "total_cost", "++", None)])
        self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE +
                   "\t(rel->pages)++;\n\t(cost.total_cost)++;\n"))
        self.assert_flagged("writes rel->pages, an input", "writes cost ('cost.total_cost)++')")

    def test_core_include_alias_cannot_leave_lakehouse_after_entering_it(self):
        core = self.root / "src/include"
        core.mkdir()
        (self.lake / "stock").mkdir()
        (core / "bridge").symlink_to(self.lake / "stock", target_is_directory=True)
        (self.lake.parent / "neighbor.h").write_text('#include "lakehouse/lakehouse_fdw.h"\n')
        self.append(guard.SHARED[1], '#include <bridge/../../neighbor.h>\n')
        self.assert_flagged("includes bridge/../../neighbor.h, which is not one")
        (core / "bridge").unlink()
        (core / "bridge").symlink_to("../backend/access/lakehouse/stock/../..", target_is_directory=True)
        self.write(guard.SHARED[1], SHARED_H + '#include <bridge/neighbor.h>\n')
        self.assert_flagged("includes bridge/neighbor.h, which is not one")

    def test_bare_control_conditions_cannot_hide_prefix_writes(self):
        self.write("managed_scan.c", MANAGED.replace("\tif (lakehouse_read_partial_shape",
                   "\tif (rel->tuples) ++rel->pages;\n\tif (shape.workers) ++shape.workers;\n"
                   "\tif (lakehouse_read_partial_shape"))
        self.assert_flagged("writes rel->pages, an input", "writes the partial shape shape")
        self.write("managed_scan.c", MANAGED.replace("\tif (lakehouse_read_partial_shape",
                   "\tif (rel) (rel->pages)++;\n\tif (rel) (path->total_cost)++;\n"
                   "\tif (lakehouse_read_partial_shape"))
        self.assert_flagged("writes rel->pages, an input", "changes total_cost with '++'")

    def test_splicing_does_not_join_separate_logical_directives(self):
        self.append(guard.SHARED[1], 'extern int model_option;\n')
        self.write("helpers.c", '#define UNUSED ' + '\\' * 2 + '\n\n#define model_option other_option\n')
        self.assert_flagged("helpers.c:3: a macro is named like the model's model_option")

    def test_member_at_start_of_aggregate_is_not_a_file_scope_object(self):
        self.write("helpers.c", "struct Holder {LakehouseReadCost cost;};\n")
        self.assertEqual(self.problems(), [
            "helpers.c:1: may not embed a LakehouseReadCost in an aggregate"])

    def test_macros_and_aggregates_cannot_hide_the_model_type(self):
        self.append("managed_scan.c", "\n#define ReadAlias LakehouseReadCost\n")
        self.assert_flagged("a macro names the LakehouseReadCost type")
        self.write("managed_scan.c", MANAGED + "\nstatic Cost\nfabricate(void)\n{\n"
                   "\tstruct Holder { LakehouseReadCost value; } holder = {{0, 1}};\n"
                   "\treturn holder.value.total_cost;\n}\n")
        self.assert_flagged("may not embed a LakehouseReadCost in an aggregate")

    def test_prefix_typedef_cast_and_grouped_pointer_are_distinct(self):
        self.assertEqual(list(guard.cost_writes('value = (++p)->total_cost;')), [])
        self.append("managed_scan.c", "\nstatic void\nupdate(Path *p)\n{\n"
                    "\ttypedef double LocalCost;\n\t(void) (LocalCost) ++p->total_cost;\n}\n")
        self.assert_flagged("changes total_cost with '++'")

    def test_ignored_call_argument_does_not_hide_nested_cost_write(self):
        self.append("managed_scan.c", "\nstatic void\nupdate(Path *a, Path *b)\n{\n"
                    "\t*slot_for(a->startup_cost) = (b->total_cost = 0.0);\n}\n")
        self.assert_flagged("sets total_cost from '0.0)'")

    def test_parenthesized_model_cost_receiver_is_not_writable(self):
        self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE +
                   "\tLakehouseReadCost other = lakehouse_read_cost(rel->rows, rel->pages);\n"
                   "\t(cost).total_cost = other.total_cost;\n"))
        self.assert_flagged("writes cost ('cost).total_cost =')")
        self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE +
                   "\tLakehouseReadCost other = lakehouse_read_cost(rel->rows, rel->pages);\n"
                   "\t(cost.total_cost) = other.total_cost;\n"))
        self.assert_flagged("writes cost ('cost.total_cost) =')")

    def test_parenthesized_direct_lvalues_are_writes(self):
        self.write("managed_scan.c", MANAGED.replace(PLAIN_WRITE, PLAIN_WRITE +
                   "\t(rel->pages) |= 1;\n\t(path->total_cost) = 0;\n\t(rel)->pages = 0;\n"
                   "\tLakehouseReadCost (made_up) = {0, 0};\n\t(cost) = made_up;\n"))
        problems = self.assert_flagged("writes rel->pages, an input", "sets total_cost from '0'",
                                       "builds a LakehouseReadCost by hand", "writes cost ('cost) =')")
        self.assertGreaterEqual(sum("writes rel->pages" in p for p in problems), 2)

    def test_bitwise_and_shift_assignment_are_writes(self):
        for operator in ("<<=", ">>=", "&=", "|=", "^="):
            self.write("managed_scan.c", MANAGED.replace(
                PLAIN_WRITE, PLAIN_WRITE + f"\trel->pages {operator} 1;\n"))
            self.assert_flagged("writes rel->pages, an input")

    def test_model_names_exclude_bounds_initializers_and_attributes(self):
        self.write("lakehouse.h", "struct ModelRecord;\n")
        self.write(guard.SHARED[1], SHARED_H + """
%:define irrelevant ignored
static const bool model_flag = true, model_other = false;
extern int model_counts[Max(3, 4)];
extern int model_value, model_get(Oid), model_tick(void);
extern _Atomic(int) model_state;
pg_attribute_aligned(16) extern int model_aligned;
extern _Alignas(GuardAlignment) int model_alignas;
extern int model_digraph<:GuardCount:>;
extern int Δmodel_hook;
__extension__ extern int (model_extension);
extern int model_setting __asm__("other_symbol");
extern PGDLLIMPORT int (model_option);
CATALOG(lakehouse, 1247) BKI_BOOTSTRAP { int col; } FormData_lakehouse;
extern int model_braced[sizeof((int[]){1, 2})];
#include "lakehouse.h"
extern const struct ModelRecord *model_record;
extern struct ModelOpaque *model_opaque;
pg_nodiscard extern BlockNumber (model_probe)(void);
extern ImportedCount (model_points[2]);
extern int (model_nested(void));
extern enum { MODEL_EMPTY, MODEL_READY } model_state_fn(ExternalArg);
static inline enum { MODEL_OK } model_enum_fn(void) { return MODEL_OK; }
extern PlanningLimit (model_limit);
[[deprecated]] extern int model_deprecated;
typedef struct ModelContainer{enum { MODEL_MODE = 1 } mode;}ModelContainer;
typedef struct ModelDistinct{int field;}ModelDistinctType;
extern __attribute__((noreturn)) void model_abort(void);
extern void (*const model_hook)(void);
extern int (model_function)(void);
typedef enum ModelTag { MODEL_FIRST = 1, MODEL_SECOND } ModelEnum;
static inline void model_inline(void) pg_attribute_unused()
{
    (void) 0;
}
extern double model_after;
""")
        self.assertEqual(guard._model_names(self.root), {
            "model_flag", "model_other", "model_counts", "model_abort", "model_hook",
            "model_value", "model_get", "model_tick", "model_state", "model_aligned", "FormData_lakehouse",
            "model_alignas", "model_digraph", "Δmodel_hook", "model_extension", "model_setting", "model_option",
            "model_braced", "model_record", "model_limit", "model_deprecated",
            "ModelOpaque", "model_opaque", "model_probe", "model_points", "model_nested",
            "MODEL_EMPTY", "MODEL_READY", "model_state_fn", "MODEL_OK", "model_enum_fn",
            "ModelContainer", "MODEL_MODE", "ModelDistinct", "ModelDistinctType",
            "model_function", "ModelTag", "MODEL_FIRST", "MODEL_SECOND", "ModelEnum",
            "model_inline", "model_after",
        })
        self.append("managed_scan.c", "\n#define model_flag 0\n#define MODEL_SECOND 20\n")
        self.assert_flagged("a macro is named like the model's model_flag",
                            "a macro is named like the model's MODEL_SECOND")

    def test_the_models_names_are_read_from_every_declaration_form(self):
        # Functions, with or without `extern`, split across lines, defined in
        # the header; comma-separated declarators after any declarator;
        # typedefs of every kind, nested braces included; a struct's members
        # and a function's statements are not names.
        header = ("#ifndef LAKEHOUSE_READ_PLANNING_H\n#define LAKEHOUSE_READ_PLANNING_H\n"
                  "extern double lakehouse_plan_rows_scale, lakehouse_plan_rows_max;\n"
                  "extern bool lakehouse_re\\\nad_cost(double, unsigned);\n"
                  "typedef unsigned long LakehousePages;\n"
                  "typedef int LakehouseCounts[4];\n"
                  "typedef bool (*LakehouseSizerFn) (void);\n"
                  "typedef struct\n{\n\tCost\t\ttotal_cost;\n} LakehouseReadCost;\n"
                  "typedef struct LakehouseNote *LakehouseNotePtr;\n"
                  "extern bool lakehouse_size_hook(void);\n"
                  "extern char *lakehouse_str(int c), lakehouse_extra;\n"
                  "typedef int (*lakehouse_cmp)(const void *, const void *), lakehouse_int;\n"
                  "static inline bool lakehouse_inline(void)\n{\n\treturn lakehouse_extra != NULL;\n}\n"
                  "typedef struct LakehouseOuter\n{\n\tstruct\n\t{\n\t\tint\t\tx;\n\t} lakehouse_inner;\n"
                  "\tint\t\ty;\n} LakehouseOuter;\n"
                  "struct LakehouseTag;\n"
                  "bool lakehouse_no_extern(void);\n"
                  "extern int (*lakehouse_get(void)) (int);\n"
                  "#endif\n")
        self.write(guard.SHARED[1], header)
        names = guard._model_names(self.root)
        self.assertEqual(names, {
            "lakehouse_plan_rows_scale", "lakehouse_plan_rows_max", "lakehouse_read_cost", "LakehousePages",
            "LakehouseCounts", "LakehouseSizerFn", "LakehouseReadCost", "LakehouseNote", "LakehouseNotePtr",
            "lakehouse_size_hook", "lakehouse_str", "lakehouse_extra", "lakehouse_cmp", "lakehouse_int",
            "lakehouse_inline", "LakehouseOuter", "LakehouseTag", "lakehouse_no_extern", "lakehouse_get"})
        self.assertEqual(self.problems(), [])
        # So a macro named like any of them is refused, and one named like a
        # struct's member is not.
        line = MANAGED.count("\n") + 2
        for macro_name in ("lakehouse_read_cost", "LakehousePages", "lakehouse_size_hook", "lakehouse_extra",
                           "lakehouse_cmp", "lakehouse_inline", "LakehouseOuter", "LakehouseTag",
                           "lakehouse_get"):
            self.write("managed_scan.c", MANAGED + f"\n#define {macro_name} my_cost\n")
            self.assert_flagged(f"managed_scan.c:{line}: a macro is named like the model's {macro_name}")
        self.write("managed_scan.c", MANAGED + "\n#define lakehouse_inner my_cost\n#define x my_cost\n")
        self.assertEqual(self.problems(), [])

    def test_a_bracketed_path_below_the_top_level_is_refused_and_a_bare_name_is_a_limit(self):
        # The quoting of the path does not matter: the file is the directory's.
        (self.lake / "sub").mkdir()
        (self.lake / "sub" / "aliases.h").write_text("#define C cost_seqscan\n")
        line = MANAGED.count("\n") + 2
        for form in ("#include <sub/aliases.h>\n", "#include \"./sub/aliases.h\"\n", "#include <./sub/aliases.h>\n"):
            self.write("managed_scan.c", MANAGED + "\n" + form)
            problems = self.problems()
            self.assertEqual(len(problems), 1, form)
            self.assertTrue(problems[0].startswith(f"managed_scan.c:{line}: includes "), (form, problems))
        # A bare name that only the compiler's include path would find there
        # is out of reach: the guard does not follow that path. The docstring
        # says so, and this pins it.
        self.write("managed_scan.c", MANAGED + "\n#include <aliases.h>\n")
        self.assertEqual(self.problems(), [])

    def test_a_cost_member_s_name_is_not_passed_as_an_argument(self):
        # In a face, a cost carried by hand under a member's name.
        self.append("managed_scan.c", "\nstatic void set_costs(Path *p, Cost startup_cost, Cost total_cost);\n\n"
                                      "static void shave(Path *p, Cost startup_cost, Cost total_cost)\n{\n"
                                      "\tset_costs(p, startup_cost, total_cost);\n}\n")
        self.assert_flagged("passes the cost member's name startup_cost as an argument",
                            "passes the cost member's name total_cost as an argument")
        # In another source, a setter macro that assigns through a parameter.
        self.write("managed_scan.c", MANAGED)
        self.write("helpers.c", "#define SETF(p, f, v) ((p)->f = (v))\n\nstatic void\ndiscount(Path *path)\n"
                  "{\n\tSETF(path, total_cost, 1.0);\n}\n")
        self.assert_flagged("discount prices work outside the read model (passes total_cost)")



    def test_a_cost_of_another_relation_passes_and_pins_the_declared_limit(self):
        # The guard follows a cost by its name and its members, not by the
        # relation it was computed for. The docstring says so.
        other = MANAGED.replace(
            "lakehouse_managed_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel)",
            "lakehouse_managed_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, RelOptInfo *other)"
            ).replace("\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n",
                      "\tcost = lakehouse_read_cost(other->rows, other->pages);\n")
        self.assertNotEqual(other, MANAGED)
        self.write("managed_scan.c", other)
        self.assertEqual(self.problems(), [])

    def test_an_include_is_read_however_it_is_written(self):
        # An include continued onto the next line, a splice around its keyword,
        # a comment opened on its line and closed below: all legal, and read.
        for text in ('#include \\\n"math.h"\n', "# \\\ninclude <math.h>\n", "#inc\\\nlude <math.h>\n",
                     '#include "nodes/nodes.h" /* a\n   comment */\n', "#include <math.h> // fine\n",
                     "#define A(x) \\\n\t((x) + 1)\n#define B(x) \\\n\t((x) + 2)\n#include <math.h>\n"):
            for name, base in ((guard.SHARED[1], SHARED_H), (guard.SHARED[0], SHARED_C),
                               ("managed_scan.c", MANAGED), ("helpers.c", "")):
                self.write(name, base + "\n" + text)
                self.assertEqual(self.problems(), [], (name, text))
        (self.lake / "helpers.c").unlink()
        # The same spellings are refused where they include what may not be included.
        (self.lake / "sub").mkdir()
        (self.lake / "sub" / "aliases.h").write_text("#define C cost_seqscan\n")
        self.write("managed_scan.c", MANAGED + '\n#include \\\n\t"sub/aliases.h"\n')
        self.assert_flagged("managed_scan.c:36: includes sub/aliases.h, which is not one of the lakehouse directory's "
                            "top-level files")
        self.write("managed_scan.c", MANAGED)
        for text in ('#include \\\n"lakehouse_fdw.h"\n', "# \\\ninclude <lakehouse_tableam.h>\n",
                     '#include "lakehouse_fdw.h" /* a\n   comment */\n'):
            self.write(guard.SHARED[1], SHARED_H + "\n" + text)
            self.assertEqual(len(self.problems()), 1, text)
            self.assertIn("includes face header", self.problems()[0])

    def test_main_exits_nonzero_exactly_when_there_are_problems(self):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(guard.main(["--root", str(self.root)]), 0)
            self.write("lakehouse.h", "#define TC total_cost\n")
            self.assertEqual(guard.main(["--root", str(self.root)]), 1)
        self.assertIn("1 problems", err.getvalue())



if __name__ == "__main__":
    unittest.main()
