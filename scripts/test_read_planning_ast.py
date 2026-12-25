"""Tests for the clang-AST fallback (check_read_planning_ast.py).

The fixtures are self-contained C: a stub of the core types and of the model
header, and a miniature of each face. They need libclang (the `libclang` pip
package) and are skipped with a reason without it; CI installs it.

Each `deferred` case names a lexical tile (scripts/read_planning_tiles) the
text guard cannot decide; the AST check must decide it.
"""

import os
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_read_planning_ast as ast_guard  # noqa: E402

CINDEX, REASON = ast_guard.bindings()

CORE = """\
#include <stdbool.h>
typedef double Cost;
typedef unsigned int BlockNumber;
typedef struct PlannerInfo PlannerInfo;
typedef struct Path { int pathtype; Cost startup_cost; Cost total_cost; } Path;
typedef struct RelOptInfo { double rows; BlockNumber pages; double tuples; } RelOptInfo;
typedef struct ForeignPath { Path path; } ForeignPath;
typedef struct CustomPath { Path path; } CustomPath;
extern ForeignPath *create_foreignscan_path(PlannerInfo *root, RelOptInfo *rel, void *target,
                                            double rows, int disabled, Cost startup_cost,
                                            Cost total_cost, void *pathkeys);
extern void add_path(RelOptInfo *rel, Path *path);
"""
MODEL = """\
#include "core.h"
typedef struct LakehouseReadSizer { int unused; } LakehouseReadSizer;
typedef struct LakehouseReadCost { Cost startup_cost; Cost total_cost; } LakehouseReadCost;
typedef struct LakehousePartialShape { int workers; bool small; } LakehousePartialShape;
extern bool lakehouse_read_size(PlannerInfo *root, RelOptInfo *rel,
                                const LakehouseReadSizer *sizer, void *arg);
extern LakehouseReadCost lakehouse_read_cost(double rows, BlockNumber pages);
extern bool lakehouse_read_partial_shape(RelOptInfo *rel, LakehousePartialShape *shape);
extern void lakehouse_read_cost_partial(Path *path, RelOptInfo *rel, LakehouseReadCost cost,
                                        const LakehousePartialShape *shape);
"""
SIZE_CALL = "\t(void) lakehouse_read_size(root, rel, &managed_sizer, 0);\n"
PRICE_WRITE = "\t\tpath->total_cost = cost.total_cost;\n"
MADE = "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);\n"
MANAGED = """\
/* priced as 10·pages + 10·rows·cpu_operator_cost: clang offsets count bytes */
#include "read_planning.h"
static const LakehouseReadSizer managed_sizer = {0};

void
lakehouse_managed_rel_size(PlannerInfo *root, RelOptInfo *rel)
{
\t(void) lakehouse_read_size(root, rel, &managed_sizer, 0);
}

static void
lakehouse_managed_price_plain_reads(RelOptInfo *rel, Path *path)
{
\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, rel->pages);
\tif (path->pathtype == 1)
\t{
\t\tpath->startup_cost = cost.startup_cost;
\t\tpath->total_cost = cost.total_cost;
\t}
\tadd_path(rel, path);
}

static CustomPath *
make_path(CustomPath *cpath, LakehouseReadCost cost)
{
\tcpath->path.startup_cost = cost.startup_cost;
\tcpath->path.total_cost = cost.total_cost;
\treturn cpath;
}

void
lakehouse_managed_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, CustomPath *cpath, Path *ppath)
{
\tLakehouseReadCost cost;
\tLakehousePartialShape shape;

\tcost = lakehouse_read_cost(rel->rows, rel->pages);
\tif (lakehouse_read_partial_shape(rel, &shape))
\t\tlakehouse_read_cost_partial(ppath, rel, cost, &shape);
\t(void) make_path(cpath, cost);
\tlakehouse_managed_price_plain_reads(rel, ppath);
}
"""
FDW = """\
#include "read_planning.h"
static const LakehouseReadSizer sizer = {0};

void
lakehouse_GetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel)
{
\tif (lakehouse_read_size(root, baserel, &sizer, 0))
\t\treturn;
}

void
lakehouse_GetForeignPaths(PlannerInfo *root, RelOptInfo *baserel)
{
\tLakehouseReadCost cost;
\tLakehousePartialShape shape;
\tForeignPath *path;

\tcost = lakehouse_read_cost(baserel->rows, baserel->pages);
\tpath = create_foreignscan_path(root, baserel, 0, baserel->rows, 0,
\t\t\t\t\t\t\t\t   cost.startup_cost, cost.total_cost, 0);
\tadd_path(baserel, &path->path);
\tif (lakehouse_read_partial_shape(baserel, &shape))
\t\tlakehouse_read_cost_partial(&path->path, baserel, cost, &shape);
}
"""
NOCALL = "managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size (read_planning.h) [ast]"


@unittest.skipIf(CINDEX is None, f"clang AST check unavailable: {REASON}")
class ReadPlanningAstTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        (self.dir / "core.h").write_text(CORE)
        (self.dir / "read_planning.h").write_text(MODEL)

    def check(self, name, text, extra=None):
        for header, body in (extra or {}).items():
            target = self.dir / header
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(body)
        path = self.dir / name
        path.write_text(text)
        return ast_guard.check_source(CINDEX, name, path, ["-I", str(self.dir), "-std=gnu17", "-w"]
                                      + (["-resource-dir", ast_guard.resource_dir()]
                                         if ast_guard.resource_dir() else []))

    def managed(self, old, new, extra=None):
        self.assertEqual(MANAGED.count(old), 1, old)
        return self.check("managed_scan.c", MANAGED.replace(old, new), extra)

    def assert_flagged(self, problems, *fragments):
        for fragment in fragments:
            self.assertTrue(any(fragment in problem for problem in problems), (fragment, problems))

    def test_miniature_faces_pass(self):
        self.assertEqual(self.check("managed_scan.c", MANAGED), [])
        self.assertEqual(self.check("fdw_plan.c", FDW), [])

    def test_write_operator_supplied_by_an_include_or_macro(self):
        helper = '\nvoid\nprobe(Path *p, LakehouseReadCost cost)\n{\n%s\n}\n'
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            cases = (
                ('p->total_cost\n#include "op.h"\n42;', '=', 'sets total_cost from a value'),
                ('p->total_cost\n#include "op.h"\n1;', '+=', "changes total_cost with '+='"),
                ('#define SET_COST =\n p->total_cost SET_COST 42;', '', 'sets total_cost from a value'),
                ('#define INCREMENT(x) ++(x)\n INCREMENT(p->total_cost);', '', "changes total_cost with '++'"),
            )
            for statement, operator, fragment in cases:
                with self.subTest(face=face, statement=statement):
                    self.assert_flagged(self.check(face, source + helper % statement, {'op.h': operator + '\n'}),
                                        fragment)
            with self.subTest(face=face, correct_model_assignment=True):
                statement = 'p->total_cost\n#include "op.h"\ncost.total_cost;'
                self.assertEqual(self.check(face, source + helper % statement, {'op.h': '=\n'}), [])
            with self.subTest(face=face, read_only_comparison=True):
                statement = '(void)(p->total_cost\n#include "op.h"\n42);'
                self.assertEqual(self.check(face, source + helper % statement, {'op.h': '>\n'}), [])
                statement = '#define COMPARE >\n (void)(p->total_cost COMPARE 42);'
                self.assertEqual(self.check(face, source + helper % statement), [])

    def test_ast_compound_operators_keep_their_diagnostic_spellings(self):
        operators = ('*=', '/=', '%=', '+=', '-=', '<<=', '>>=', '&=', '^=', '|=')
        writes = ''.join(f' p->total_cost {operator} 1;\n' for operator in operators)
        helper = '\nstruct ProbeCost { int total_cost; };\nvoid\nprobe(struct ProbeCost *p)\n{\n' + writes + '}\n'
        problems = self.check('managed_scan.c', MANAGED + helper)
        self.assertEqual(len(problems), len(operators))
        for operator in operators:
            self.assert_flagged(problems, f"changes total_cost with '{operator}'")

    def test_foreign_path_costs_through_fixed_function_pointers(self):
        start = '\tpath = create_foreignscan_path('
        costs = 'cost.startup_cost, cost.total_cost, 0);'
        typedef = 'typedef __typeof__(&create_foreignscan_path) PathBuilder;\n'
        diagnostic = "passes create_foreignscan_path costs that are not one model cost's members [ast]"
        cases = (
            ('', '', '(&create_foreignscan_path)'),
            ('', '', '(*(&create_foreignscan_path))'),
            (typedef + 'static PathBuilder const builder = &create_foreignscan_path;\n', '', 'builder'),
            (typedef, '\tconst PathBuilder builder = create_foreignscan_path;\n', '(*builder)'),
            (typedef + '#include "builder.h"\n', '', 'CALL_BUILDER'),
        )
        for file_setup, block_setup, callee in cases:
            with self.subTest(callee=callee):
                source = FDW.replace('void\nlakehouse_GetForeignPaths', file_setup + 'void\nlakehouse_GetForeignPaths')
                source = source.replace(start, block_setup + f'\tpath = {callee}(')
                extra = {'builder.h': 'static PathBuilder const builder = create_foreignscan_path;\n'
                                      '#define CALL_BUILDER (*builder)\n'}
                self.assertEqual(self.check('fdw_plan.c', source, extra), [])
                problems = self.check('fdw_plan.c', source.replace(costs, '1, 2, 0);'), extra)
                self.assertEqual(len(problems), 1, problems)
                self.assert_flagged(problems, diagnostic)

    def test_foreign_path_check_leaves_opaque_pointers_and_other_callees_alone(self):
        start = '\tpath = create_foreignscan_path('
        typedef = 'typedef __typeof__(&create_foreignscan_path) PathBuilder;\n'
        other = 'extern __typeof__(create_foreignscan_path) other_builder;\n'
        cases = (
            ('', '\tPathBuilder builder = create_foreignscan_path;\n\tbuilder = other_builder;\n'),
            ('', '\tPathBuilder const volatile builder = create_foreignscan_path;\n'),
            ('', '\tPathBuilder const first = create_foreignscan_path;\n'
                 '\tPathBuilder const builder = first;\n'),
            ('extern PathBuilder const builder;\n', ''),
            ('PathBuilder const builder = create_foreignscan_path;\n', ''),
            ('static PathBuilder const builder = create_foreignscan_path;\n',
             '\tPathBuilder const builder = other_builder;\n'),
        )
        for file_setup, block_setup in cases:
            with self.subTest(file_setup=file_setup, block_setup=block_setup):
                source = FDW.replace('void\nlakehouse_GetForeignPaths',
                                     typedef + other + file_setup + 'void\nlakehouse_GetForeignPaths')
                source = source.replace(start, block_setup + '\tpath = builder(')
                source = source.replace('cost.startup_cost, cost.total_cost, 0);', '1, 2, 0);')
                self.assertEqual(self.check('fdw_plan.c', source), [])

    def test_fixed_pointer_does_not_satisfy_a_required_direct_model_call(self):
        self.assertEqual(self.managed(SIZE_CALL,
                                      '\t__typeof__(&lakehouse_read_size) const size = lakehouse_read_size;\n'
                                      '\t(void) size(root, rel, &managed_sizer, 0);\n'), [NOCALL])

    def test_builtin_memcpy_into_a_path_cost_member(self):
        helper = '\nvoid probe(Path *path, const Cost *source) { %s; }\n'
        copies = (
            '__builtin_memcpy((void *)&(path->startup_cost), source, sizeof(Cost))',
            '__builtin___memcpy_chk(&path->total_cost, source, sizeof(Cost), sizeof(Cost))',
            'COPY_COST(path->startup_cost, source)',
        )
        define = '#define COPY_COST(field, src) __builtin_memcpy(&(field), (src), sizeof(field))\n'
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for copy in copies:
                with self.subTest(face=face, copy=copy):
                    problems = self.check(face, source + define + helper % copy)
                    self.assertEqual(len(problems), 1, problems)
                    field = 'startup_cost' if 'startup_cost' in copy else 'total_cost'
                    self.assert_flagged(problems, f'copies bytes into Path.{field} with a memcpy builtin [ast]')

    def test_builtin_memcpy_with_extension_and_typeof_spelling(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for builtin, extra_arg in (('__builtin_memcpy', ''), ('__builtin___memcpy_chk', ', sizeof(*source)')):
                for callee, dest in ((builtin, '(__typeof__((void *) 0)) &path->total_cost'),
                                     (f'(__extension__ {builtin})', '&path->total_cost'),
                                     (builtin, '(__extension__ &path->total_cost)')):
                    with self.subTest(face=face, callee=callee, dest=dest):
                        helper = ('\nvoid probe(Path *path, const Cost *source) { (void) '
                                  f'{callee}({dest}, source, sizeof(*source){extra_arg}); }}\n')
                        problems = self.check(face, source + helper)
                        self.assertEqual(len(problems), 1, problems)
                        self.assert_flagged(problems, 'copies bytes into Path.total_cost with a memcpy builtin [ast]')

    def test_builtin_memcpy_in_potentially_evaluated_statement_context(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for builtin, extra_arg in (('__builtin_memcpy', ''), ('__builtin___memcpy_chk', ', sizeof(*source)')):
                copy = f'{builtin}(&path->total_cost, source, sizeof(*source){extra_arg})'
                real_copy = copy.replace('&path->', '&__real__ path->', 1)
                cases = (
                    (f'if (enabled) {{ (void) {real_copy}; }}', 1),
                    (f'for (; enabled; --enabled) {{ {copy}; }}', 1),
                    (f'do {{ (void) {copy}; }} while (0);', 1),
                    (f'__attribute__((nomerge)) {{ {copy}; }}', 1),
                    (f'if (enabled) __attribute__((nomerge)) {{ {copy}; }}', 1),
                    (f'__attribute__((nomerge)) {copy};', 1),
                    (f'if (enabled) __attribute__((nomerge)) {copy};', 0),
                    (f'goto write_cost; write_cost: {copy};', 1),
                    (f'switch (enabled) {{ case 1: {copy}; break; default: {copy}; }}', 2),
                    (f'if (enabled) write_cost: {copy};', 0),
                    (copy.replace('&path->total_cost', '&_Generic(0, int: path->total_cost)') + ';', 1),
                    ('Cost other; ' + copy.replace('&path->total_cost',
                                                   '&_Generic(0, int: other, default: path->total_cost)') + ';', 0),
                    (f'(void) sizeof({copy});', 0),
                    (f'(void) (__typeof__({copy})) 0;', 0),
                    (f'(void) sizeof(({{ {copy}; 1; }}));', 0),
                    (f'(void) _Generic(0, int: 0, default: {copy});', 0),
                )
                for statement, expected in cases:
                    with self.subTest(face=face, statement=statement):
                        helper = ('\nvoid probe(Path *path, const Cost *source, int enabled)\n'
                                  f'{{ {statement} }}\n')
                        problems = self.check(face, source + helper)
                        self.assertEqual(len(problems), expected, problems)
                        if expected:
                            self.assert_flagged(problems, 'copies bytes into Path.total_cost with a memcpy builtin')

    def test_builtin_memcpy_checks_only_nonempty_copies_to_a_proved_path_cost(self):
        helper = ('\nvoid probe(Path *path, Cost *other, __SIZE_TYPE__ n)\n'
                  '{\n    %s;\n}\n')
        for statement in (
            '__builtin_memcpy(other, &path->total_cost, sizeof(Cost))',
            '__builtin_memcpy(&path->total_cost, other, sizeof(Cost) - sizeof(Cost))',
            '__builtin_memcpy(&path->total_cost, other, n)',
            'Cost *alias = &path->total_cost; __builtin_memcpy(alias, other, sizeof(Cost))',
            'struct Path { Cost total_cost; } local; __builtin_memcpy(&local.total_cost, other, sizeof(Cost))',
        ):
            with self.subTest(statement=statement):
                self.assertEqual(self.check('managed_scan.c', MANAGED + helper % statement), [])

    def test_copy_builtin_checks_the_declaration_each_call_references(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for builtin, extra_arg in (('__builtin_memcpy', False), ('__builtin___memcpy_chk', True)):
                with self.subTest(face=face, builtin=builtin):
                    params = 'void *, const void *, __SIZE_TYPE__' + (', __SIZE_TYPE__' if extra_arg else '')
                    args = '&path->total_cost, source, sizeof(*source)' + (', sizeof(*source)' if extra_arg else '')
                    copy = ('\nvoid %s(Path *path, const Cost *source)\n'
                            f'{{ (void) {builtin}({args}); }}\n')
                    implicit = copy % 'implicit_copy'
                    text = source + implicit + f'extern void *{builtin}({params});\n' + copy % 'explicit_copy'
                    line = (source + implicit).count('\n')
                    self.assertEqual(self.check(face, text),
                                     [f'{face}:{line}: copies bytes into Path.total_cost with a memcpy builtin [ast]'])

    def test_memcpy_ignores_libc_and_explicit_builtin_lookalikes(self):
        cases = (
            ('#include <string.h>\n', 'memcpy', 'sizeof(*source)'),
            ('static int __builtin_memcpy(Cost *out, const Cost *in, int n) { return n; }\n',
             '__builtin_memcpy', '8'),
            ('static int __builtin___memcpy_chk(Cost *out, const Cost *in, int n, int max) { return n; }\n',
             '__builtin___memcpy_chk', '8, 8'),
            ('extern void *__builtin_memcpy(void *, const void *, __SIZE_TYPE__) __asm__("copy_nothing");\n',
             '__builtin_memcpy', 'sizeof(*source)'),
        )
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for declaration, name, length in cases:
                with self.subTest(face=face, name=name, declaration=declaration):
                    helper = ('\nvoid probe(Path *path, const Cost *source) { (void) '
                              f'{name}(&path->total_cost, source, {length}); }}\n')
                    self.assertEqual(self.check(face, source + declaration + helper), [])

    def test_direct_rule_violations(self):
        cases = {
            PRICE_WRITE: ("\t\tpath->total_cost = 42;\n", "sets total_cost from a value"),
            "\tadd_path(rel, path);\n": ("\tpath->total_cost *= 2;\n\tadd_path(rel, path);\n",
                                         "changes total_cost with '*='"),
            MADE: ("\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows * 2, rel->pages);\n",
                   "calls lakehouse_read_cost with something other"),
            "\tif (path->pathtype == 1)\n": ("\trel->rows = 1;\n\tif (path->pathtype == 1)\n",
                                             "writes rows of a RelOptInfo"),
            "static void\nlakehouse_managed_price_plain_reads": ("static LakehouseReadCost fake = {0, 1};\nstatic void\nlakehouse_managed_price_plain_reads",
                                         "declares LakehouseReadCost fake outside a function"),
        }
        for old, (new, fragment) in cases.items():
            with self.subTest(fragment=fragment):
                self.assert_flagged(self.managed(old, new), fragment)
        self.assert_flagged(self.managed(SIZE_CALL, ""), NOCALL)
        problems = self.check("fdw_plan.c", FDW.replace("cost.startup_cost, cost.total_cost",
                                                        "cost.startup_cost, 1e9"))
        self.assert_flagged(problems, "passes create_foreignscan_path costs")

    def test_decides_spellings_the_lexical_guard_defers(self):
        params = "PlannerInfo *, RelOptInfo *, const LakehouseReadSizer *, void *"
        fallback = ("static bool fallback(PlannerInfo *r, RelOptInfo *l, const LakehouseReadSizer *s, "
                    "void *v) { return false; }\nvoid\nlakehouse_managed_rel_size")
        size_shadow = lambda text: MANAGED.replace("void\nlakehouse_managed_rel_size", fallback).replace(
            SIZE_CALL, text)
        cases = {
            # Grouped prototypes are declarations, whatever names the type.
            "RP43-prototype": (size_shadow(f"\ttypedef bool Result; Result (lakehouse_read_size({params}));\n"),
                               NOCALL),
            "RP54-builtin": (size_shadow(f"\tbool (lakehouse_read_size({params}));\n"), NOCALL),
            "RP54-adjacent": (size_shadow(f"\ttypedef bool Result; Result(lakehouse_read_size({params}));\n"),
                              NOCALL),
            # A local pointer named like the model is not the model.
            "RP31-callback": (size_shadow(f"\ttypedef bool (*SizeFn)({params});\n\tSizeFn lakehouse_read_size = "
                                          "fallback;\n\t(void) lakehouse_read_size(root, rel, &managed_sizer, 0);\n"),
                              NOCALL),
            "RP37-parameter": (size_shadow(f"\textern void take(bool lakehouse_read_size({params}));\n"), NOCALL),
            # A macro alias or asm label is seen through.
            "RP51-write": (MANAGED.replace(PRICE_WRITE, "\t\t{ struct { Cost total_cost; } fake = {1e9};\n"
                                           "#define cost fake\n\t\tpath->total_cost = cost.total_cost;\n"
                                           "#undef cost\n\t\t}\n"),
                           "sets total_cost from a value"),
            "RP51-input": (MANAGED.replace(MADE, "#define est rows\n\trel->est *= 2;\n" + MADE),
                           "writes rows of a RelOptInfo"),
            "RP52-asm": (MANAGED.replace("static const LakehouseReadSizer", "#define ID(x) x\nextern bool "
                                         f"lakehouse_read_size({params}) ID(__asm__(\"fake_size\"));\n"
                                         "static const LakehouseReadSizer"),
                         "lakehouse_read_size is renamed at link time"),
            # Explicit dereference and casts name the same member.
            "RP39-input": (MANAGED.replace(MADE, "\t(*rel).rows *= 2;\n" + MADE), "writes rows of a RelOptInfo"),
            "RP37-receiver": (MANAGED.replace("\tadd_path(rel, path);\n",
                                              "\t++((Path *) path)->total_cost;\n\tadd_path(rel, path);\n"),
                              "changes total_cost with '++'"),
            # A ternary is not a model call, nor is a whole-struct copy a model price.
            "RP35-condition": (MANAGED.replace(MADE, "\tLakehouseReadCost cost = lakehouse_read_cost(rel->rows, "
                                               "rel->pages).total_cost ? (LakehouseReadCost) {0, 0} : "
                                               "lakehouse_read_cost(rel->rows, rel->pages);\n"),
                               "initializes cost from something other"),
            "RP53-definition": (MANAGED.replace("static const LakehouseReadSizer", "static bool lakehouse_read_size"
                                                "(PlannerInfo *r, RelOptInfo *t, const LakehouseReadSizer *s, void *a)"
                                                " { return true; }\nstatic const LakehouseReadSizer").replace(
                                                    '#include "read_planning.h"', '#include "model_types.h"'),
                                NOCALL),
            "RP54-file": (size_shadow(f"\tResult (lakehouse_read_size({params}));\n").replace(
                "static bool fallback", "typedef bool Result;\nstatic bool fallback"), NOCALL),
            "RP31-price": (MANAGED.replace(PRICE_WRITE, "\t\t{ typedef struct { Cost total_cost; } DummyCost; static const "
                                           "DummyCost cost; path->total_cost = cost.total_cost; }\n"),
                           "sets total_cost from a value"),
            "RP20-fragment": (MANAGED.replace(PRICE_WRITE, "\t\tpath->total_cost =\n#include \"fake.h\"\n\t\t;\n"),
                              "sets total_cost from a value"),
            "whole-path": (MANAGED.replace(PRICE_WRITE, "\t\t*path = *path;\n"), "assigns a whole Path"),
            "whole-relation": (MANAGED.replace(MADE, "\t*rel = *rel;\n" + MADE), "assigns a whole RelOptInfo"),
        }
        extra = {"fake.h": "42\n", "model_types.h": MODEL.split("extern bool lakehouse_read_size")[0]
                 + "extern LakehouseReadCost lakehouse_read_cost(double rows, BlockNumber pages);\n"
                 "extern bool lakehouse_read_partial_shape(RelOptInfo *rel, LakehousePartialShape *shape);\n"
                 "extern void lakehouse_read_cost_partial(Path *path, RelOptInfo *rel, LakehouseReadCost cost,\n"
                 "                                        const LakehousePartialShape *shape);\n"}
        for tile, (text, fragment) in cases.items():
            with self.subTest(tile=tile):
                self.assert_flagged(self.check("managed_scan.c", text, extra), fragment)

    def test_model_cost_members_cannot_escape_by_address(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for field, address in (('total_cost', '&((cost).total_cost)'),
                                   ('startup_cost', 'ADDRESS(cost.startup_cost)'),
                                   ('total_cost', '&pointer->total_cost'),
                                   ('total_cost', '&FIELD(cost)'),
                                   ('total_cost', '&__real__ cost.total_cost'),
                                   ('total_cost', '&__builtin_choose_expr(1, cost.total_cost, cost.total_cost)'),
                                   ('startup_cost', '&_Generic(0, int: cost.startup_cost)')):
                with self.subTest(face=face, address=address):
                    tail = ('\n#include "address.h"\nextern void tweak(Cost *);\n'
                            'typedef LakehouseReadCost Price;\nvoid\nprobe(Price cost, Price *pointer)\n'
                            f'{{\n tweak({address});\n}}\n')
                    problems = self.check(face, source + tail, {'address.h': '#define ADDRESS(x) (&(x))\n'
                                                               '#define FIELD(x) (__extension__ ((x).total_cost))\n'})
                    self.assert_flagged(problems, f'takes the address of member {field} of a LakehouseReadCost')

    def test_whole_model_cost_address_still_fails(self):
        tail = ('\n#define ADDRESS(x) (&(x))\nextern void tweak(LakehouseReadCost *);\n'
                'void\nprobe(LakehouseReadCost cost)\n{ tweak(ADDRESS(cost)); }\n')
        self.assert_flagged(self.check('managed_scan.c', MANAGED + tail),
                            'takes the address of cost, a LakehouseReadCost')

    def test_address_of_unrelated_cost_fields_stays_clean(self):
        tail = ('\nstruct Other { Cost total_cost; };\nextern void inspect(Cost *);\n'
                'void\nprobe(struct Other *other)\n{\n'
                ' struct LakehouseReadCost { Cost total_cost; } local;\n'
                ' inspect(&other->total_cost);\n inspect(&local.total_cost);\n'
                ' inspect(&__real__ other->total_cost);\n'
                ' inspect(&__builtin_choose_expr(1, other->total_cost, local.total_cost));\n}\n')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face):
                self.assertEqual(self.check(face, source + tail), [])

    def test_model_member_address_uses_the_actual_header_record(self):
        tail = ('\nextern void tweak(Cost *);\nvoid\nprobe(LakehouseReadCost value)\n'
                '{ tweak(&value.total_cost); }\n')
        shadow = ('\nextern void tweak(Cost *);\nvoid\nprobe(void)\n{\n'
                  '#include "shadow/read_planning.h"\n'
                  ' struct LakehouseReadCost other;\n tweak(&other.total_cost);\n}\n')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face, spelling='forward declaration'):
                self.assert_flagged(self.check(face, 'struct LakehouseReadCost;\n' + source + tail),
                                    'takes the address of member total_cost of a LakehouseReadCost')
            with self.subTest(face=face, spelling='unrelated same-named header'):
                self.assertEqual(self.check(face, source + shadow, {
                    'shadow/read_planning.h': 'struct LakehouseReadCost { Cost total_cost; };\n'}), [])

    def test_model_cost_rules_use_the_actual_header_record(self):
        tail = ('\nvoid\nprobe(LakehouseReadCost *p, LakehouseReadCost value)\n'
                '{ (*p).total_cost += 1; value = *p; LakehouseReadCost local = *p; (void) local; }\n')
        shadow = ('\nvoid\nprobe(void)\n{\n#include "shadow/read_planning.h"\n'
                  ' struct LakehouseReadCost other = {0}, copy;\n other.kept = 1;\n copy = other;\n}\n')
        fragments = ('writes member total_cost', "writes value ('=')", 'initializes local')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for prelude in ('struct LakehouseReadCost;\n',
                            'typedef struct LakehouseReadCost LakehouseReadCost;\n',
                            '#include "forward.h"\n'):
                with self.subTest(face=face, prelude=prelude):
                    forward = {'forward.h': 'struct LakehouseReadCost;\n'}
                    self.assertEqual(self.check(face, prelude + source, forward), [])
                    problems = self.check(face, prelude + source + tail, forward)
                    self.assertEqual(len(problems), 3, problems)
                    self.assert_flagged(problems, *fragments)
            with self.subTest(face=face, spelling='unrelated same-named header'):
                self.assertEqual(self.check(face, source + shadow, {
                    'shadow/read_planning.h': 'struct LakehouseReadCost { Cost kept; };\n'}), [])
            for tag in ('ReadCostData', ''):
                with self.subTest(face=face, tag=tag):
                    model = MODEL.replace('typedef struct LakehouseReadCost {', f'typedef struct {tag} {{')
                    self.assertNotEqual(model, MODEL)
                    self.assertEqual(self.check(face, source, {'read_planning.h': model}), [])
                    problems = self.check(face, source + tail)
                    self.assertEqual(len(problems), 3, problems)
                    self.assert_flagged(problems, *fragments)
                    (self.dir / 'read_planning.h').write_text(MODEL)

    def test_model_cost_member_address_at_file_scope(self):
        tail = ('\n#define ADDRESS(x) (&(x))\nstatic struct { LakehouseReadCost cost; } cached;\n'
                'Cost *alias = ADDRESS(cached.cost.total_cost);\n')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face):
                self.assert_flagged(self.check(face, source + tail),
                                    'takes the address of member total_cost of a LakehouseReadCost')

    def test_address_of_unselected_model_member_stays_clean(self):
        for expression in ('_Generic(0, float: value.total_cost, default: other->total_cost)',
                           '__builtin_choose_expr(0, value.total_cost, other->total_cost)'):
            with self.subTest(expression=expression):
                tail = ('\nstruct Other { Cost total_cost; };\nextern void tweak(Cost *);\n'
                        'void\nprobe(LakehouseReadCost value, struct Other *other)\n'
                        f'{{ tweak(&{expression}); }}\n')
                self.assertEqual(self.check('managed_scan.c', MANAGED + tail), [])

    def test_compound_literals_cannot_supply_model_costs(self):
        for face, source, rel in (('managed_scan.c', MANAGED, 'rel'), ('fdw_plan.c', FDW, 'baserel')):
            args = f', {rel}, cost, &shape)'
            self.assertIn(args, source)
            for prelude, expression in (
                    ('', '(LakehouseReadCost){0, 1}'),
                    ('#define COST_LITERAL(type) ((type){0, 1})\n', 'COST_LITERAL(LakehouseReadCost)'),
                    ('', '((Alias){ .total_cost = 1 })'),
                    ('struct LakehouseReadCost;\n', '(LakehouseReadCost){0, 1}')):
                with self.subTest(face=face, prelude=prelude, expression=expression):
                    mutated = source.replace('#include "read_planning.h"', '#include "read_planning.h"\n'
                                             'typedef LakehouseReadCost Alias;').replace(
                        args, f', {rel}, {expression}, &shape)')
                    self.assert_flagged(self.check(face, prelude + mutated),
                                        'constructs a LakehouseReadCost compound literal [ast]')

    def test_unrelated_compound_literal_is_not_a_model_cost(self):
        tail = ('\nvoid\nprobe(void)\n{\n struct LakehouseReadCost { Cost total_cost; };\n'
                ' (void) (struct LakehouseReadCost){0};\n}\n')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face):
                self.assertEqual(self.check(face, source + tail), [])

    def test_partial_shape_is_written_only_by_the_model(self):
        helper = ('\nstruct Holder { LakehousePartialShape shape; LakehousePartialShape *ref; };\nvoid\n'
                  'probe(LakehousePartialShape *p, LakehousePartialShape *s, LakehousePartialShape v,\n'
                  '\t  struct Holder *box, int n)\n{\n\t%s\n}\n')
        writes = ('p->workers = 2;', '(*p).workers++;', '++(*p).workers;', 'p->workers += 2;',
                  'p[n].small = true;', '(p++)->workers = 1;', 'v.workers = 2;', 'box->shape.workers--;',
                  'box->ref->workers = 2;', '(p->workers) = 2;')
        whole = ('*p = *s;', '*(p) = *s;', 'p[0] = *s;', '*p++ = *s;', 'v = *s;', 'box->shape = *s;',
                 '*(LakehousePartialShape *) (void *) p = *s;', '*(n ? s : p) = *s;')
        initializers = ('LakehousePartialShape local = *s; (void) local;',
                        'LakehousePartialShape local = {0}; (void) local;',
                        'typedef LakehousePartialShape Alias; Alias local = {2, true}; (void) local;')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for statements, fragment in ((writes, 'of a LakehousePartialShape'),
                                         (whole, 'assigns a whole LakehousePartialShape'),
                                         (initializers, 'initializes local, a LakehousePartialShape')):
                for statement in statements:
                    with self.subTest(face=face, statement=statement):
                        problems = self.check(face, source + helper % statement)
                        self.assertEqual(len(problems), 1, problems)
                        self.assertIn(fragment, problems[0])

    def test_partial_shape_uses_the_actual_header_record(self):
        tail = ('\nvoid\nprobe(LakehousePartialShape *p, LakehousePartialShape *s)\n'
                '{ (*p).workers++; *p = *s; LakehousePartialShape local = *s; (void) local; }\n')
        shadow = ('\nvoid\nprobe(void)\n{\n#include "shadow/read_planning.h"\n'
                  ' struct LakehousePartialShape other = {0};\n other.workers = 2;\n}\n')
        fragments = ('writes workers', 'assigns a whole', 'initializes local')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            for prelude in ('struct LakehousePartialShape;\n',
                            'typedef struct LakehousePartialShape LakehousePartialShape;\n',
                            '#include "forward.h"\n'):
                with self.subTest(face=face, prelude=prelude):
                    problems = self.check(face, prelude + source + tail,
                                          {'forward.h': 'struct LakehousePartialShape;\n'})
                    self.assertEqual(len(problems), 3, problems)
                    self.assert_flagged(problems, *fragments)
            with self.subTest(face=face, spelling='unrelated same-named header'):
                self.assertEqual(self.check(face, source + shadow, {
                    'shadow/read_planning.h': 'struct LakehousePartialShape { int workers; };\n'}), [])
            for tag in ('PartialShapeData', ''):
                with self.subTest(face=face, tag=tag):
                    model = MODEL.replace('typedef struct LakehousePartialShape {', f'typedef struct {tag} {{')
                    self.assertNotEqual(model, MODEL)
                    problems = self.check(face, source + tail, {'read_planning.h': model})
                    self.assertEqual(len(problems), 3, problems)
                    self.assert_flagged(problems, *fragments)
                    (self.dir / 'read_planning.h').write_text(MODEL)

    def test_missing_model_record_fails_closed(self):
        shape = MODEL.replace('LakehousePartialShape', 'RenamedShape')
        self.assertEqual(self.check('managed_scan.c', MANAGED.replace('LakehousePartialShape', 'RenamedShape'),
                                    {'read_planning.h': shape}), [
            'managed_scan.c: read_planning.h declares no LakehousePartialShape record, '
            'so writes to it cannot be checked [ast]'])
        # The tag is in the model header and its typedef in another file.
        typedef = 'typedef struct LakehouseReadCost LakehouseReadCost;\n'
        cost = MODEL.replace('typedef struct LakehouseReadCost {', '#include "t.h"\nstruct LakehouseReadCost {'
                             ).replace('} LakehouseReadCost;', '};')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face):
                self.assert_flagged(self.check(face, source, {'read_planning.h': cost, 't.h': typedef}),
                                    f'{face}: read_planning.h declares no LakehouseReadCost record, '
                                    'so writes to it cannot be checked [ast]')

    def test_model_typedef_of_a_pointer_fails_closed(self):
        # Every pointer type shares one empty declaration, so it identifies nothing.
        tail = '\nvoid\nprobe(Path *path, Path *other)\n{ path->total_cost = other->total_cost; }\n'
        cost = MODEL.replace('} LakehouseReadCost;', '} *LakehouseReadCost;')
        shape = MODEL.replace('} LakehousePartialShape;', '} *LakehousePartialShape;')
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face, type='cost'):
                problems = self.check(face, source.replace('cost.', 'cost->') + tail, {'read_planning.h': cost})
                self.assert_flagged(problems, 'declares no LakehouseReadCost record',
                                    'sets total_cost from a value that is not the same member')
                self.assertFalse(any('outside a function' in problem for problem in problems), problems)
            with self.subTest(face=face, type='shape'):
                self.assertEqual(self.check(face, source, {'read_planning.h': shape}), [
                    f'{face}: read_planning.h declares no LakehousePartialShape record, '
                    'so writes to it cannot be checked [ast]'])

    def test_parenthesized_model_cost_member_write(self):
        tail = '\nvoid\nprobe(LakehouseReadCost value)\n{ ((value).total_cost) = 1; }\n'
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face):
                problems = self.check(face, source + tail)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn('writes member total_cost of a LakehouseReadCost', problems[0])

    def test_partial_shape_initializers_at_file_scope_and_in_headers(self):
        for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
            with self.subTest(face=face, scope='file'):
                problems = self.check(face, source + '\nstatic LakehousePartialShape kept = {8, true};\n')
                self.assertEqual(len(problems), 1, problems)
                self.assertIn('initializes kept, a LakehousePartialShape', problems[0])
            with self.subTest(face=face, scope='header'):
                # Only the face is judged; a header is read for its types.
                self.assertEqual(self.check(face, source + '\n#include "kept.h"\n', {
                    'kept.h': 'static LakehousePartialShape kept = {8, true};\n'}), [])

    def test_partial_shape_reads_and_rebinding_stay_clean(self):
        helper = ('\nstruct Counter { int workers; };\nstruct Holder { LakehousePartialShape *ref; };\nvoid\n'
                  'probe(LakehousePartialShape *p, LakehousePartialShape *s, struct Counter *c,\n'
                  '\t  struct Holder *box, int n)\n{\n\t%s\n}\n')
        for statement in ('p = s;', '(p) = s;', 'p += 2;', '++p;', 'p--;', 'box->ref = s;',
                          'LakehousePartialShape *local = p; (void) local;',
                          'LakehousePartialShape local; (void) lakehouse_read_partial_shape(0, &local);',
                          'n = p->workers;', 'n = (p++)->workers;', 'n = n++ * p->workers;',
                          '(void) (p->workers == 2);', 'c->workers = 2;',
                          '{ struct Counter *p = c; p->workers++; (*p).workers = 3; *p = *c; }',
                          '{ typedef struct { int workers; } LakehousePartialShape;'
                          ' LakehousePartialShape own = {0}; own.workers = 2; }'):
            for face, source in (('managed_scan.c', MANAGED), ('fdw_plan.c', FDW)):
                with self.subTest(face=face, statement=statement):
                    self.assertEqual(self.check(face, source + helper % statement), [])

    def test_faithful_spellings_stay_clean(self):
        # Spellings the lexical guard trades against: real calls through
        # wrappers, grouping and typedef shadows must pass here.
        wrap = "static bool wrap(bool b) { return b; }\nvoid\nlakehouse_managed_rel_size"
        texts = {
            "wrapper": MANAGED.replace("void\nlakehouse_managed_rel_size", wrap).replace(
                SIZE_CALL, "\t(void) wrap (lakehouse_read_size(root, rel, &managed_sizer, 0));\n"),
            "grouped call": MANAGED.replace(SIZE_CALL, "\t(void) (lakehouse_read_size)(root, rel, &managed_sizer, 0);\n"),
            "shadowed typedef": MANAGED.replace("void\nlakehouse_managed_rel_size", wrap).replace(
                SIZE_CALL, "\ttypedef int W; (void) sizeof(W);\n\t{ bool (*W)(bool) = wrap; "
                           "(void) W (lakehouse_read_size(root, rel, &managed_sizer, 0)); }\n"),
            "include fragment": MANAGED.replace(PRICE_WRITE, "\t\tpath->total_cost =\n#include \"rhs.h\"\n\t\t;\n"),
        }
        for label, text in texts.items():
            with self.subTest(label=label):
                self.assertEqual(self.check("managed_scan.c", text, {"rhs.h": "cost.total_cost\n"}), [])

    def test_unparsable_face_fails_closed(self):
        self.assert_flagged(self.check("managed_scan.c", MANAGED + "\nint broken(\n"), "clang cannot parse it")


BUILD = Path(os.environ.get("READ_PLANNING_BUILD", Path(__file__).resolve().parents[1] / "build"))


@unittest.skipIf(CINDEX is None or not (BUILD / "compile_commands.json").exists(),
                 "needs libclang and a configured build (READ_PLANNING_BUILD)")
class RealFaceAstTest(unittest.TestCase):
    """The real faces with the build's flags: clean as checked in, and each
    injected violation found, so a pass is never vacuous."""

    def parse(self, name, *replacements):
        import json
        root = Path(__file__).resolve().parents[1]
        source = root / ast_guard.LAKE / name
        entries = json.loads((BUILD / "compile_commands.json").read_text())
        entry = next(e for e in entries if (Path(e["directory"]) / e["file"]).resolve() == source.resolve())
        text = source.read_text()
        for old, new in replacements:
            self.assertIn(old, text)
            text = text.replace(old, new, 1)  # the first occurrence
        with tempfile.TemporaryDirectory() as tmp:
            copy = Path(tmp) / name
            copy.write_text(text)
            args = ast_guard.compile_args(entry) + ["-I", str(source.parent)]
            return ast_guard.check_source(CINDEX, name, copy, args, entry["directory"],
                                          model_header=source.with_name(ast_guard.MODEL_HEADER))

    def test_checked_in_faces_pass_and_injections_fail(self):
        self.assertEqual(self.parse("managed_scan.c"), [])
        self.assertEqual(self.parse("fdw_plan.c"), [])
        injections = (
            ("managed_scan.c", "\t\t\tpath->total_cost = cost.total_cost;\n",
             "\t\t\tpath->total_cost = 42;\n", "sets total_cost from a value"),
            ("managed_scan.c", "\t(void) lakehouse_read_size(root, rel, &managed_sizer, rte);\n",
             "\t(void) rte;\n", "lakehouse_managed_rel_size does not call lakehouse_read_size"),
            ("managed_scan.c", "\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n",
             "\trel->rows *= 2;\n\tcost = lakehouse_read_cost(rel->rows, rel->pages);\n",
             "writes rows of a RelOptInfo"),
            ("fdw_plan.c", "cost.startup_cost, cost.total_cost,", "cost.startup_cost, 1e9,",
             "passes create_foreignscan_path costs"),
            ("managed_scan.c", "\t\tlakehouse_read_cost_partial(&ppath->path, rel, cost, &shape);\n",
             "\t\tshape.workers *= 2;\n\t\tlakehouse_read_cost_partial(&ppath->path, rel, cost, &shape);\n",
             "of a LakehousePartialShape"),
            ("fdw_plan.c", "\t\tlakehouse_read_cost_partial(&partial->path, baserel, cost, &shape);\n",
             "\t\tshape.workers++;\n\t\tlakehouse_read_cost_partial(&partial->path, baserel, cost, &shape);\n",
             "of a LakehousePartialShape"),
        )
        for name, old, new, fragment in injections:
            with self.subTest(fragment=fragment):
                problems = self.parse(name, (old, new))
                self.assertTrue(any(fragment in problem for problem in problems), (fragment, problems))

    def test_real_managed_path_cost_memcpy(self):
        replace = ('path->total_cost = cost.total_cost;',
                   'Cost supplied = 42;\n'
                   '\t\t\t__builtin_memcpy(&path->total_cost, &supplied, sizeof(supplied));')
        problems = self.parse('managed_scan.c', replace)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn('copies bytes into Path.total_cost with a memcpy builtin [ast]', problems[0])

    def test_real_foreign_path_costs_through_fixed_pointer(self):
        pointer = ('path = create_foreignscan_path(',
                   '__typeof__(&create_foreignscan_path) const builder = create_foreignscan_path;\n'
                   '\t\tpath = builder(')
        self.assertEqual(self.parse('fdw_plan.c', pointer), [])
        wrong_cost = ('cost.startup_cost, cost.total_cost,', 'cost.startup_cost, 1e9,')
        problems = self.parse('fdw_plan.c', pointer, wrong_cost)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn('passes create_foreignscan_path costs', problems[0])


class AstWiringTest(unittest.TestCase):
    """CI must run the fallback, with libclang required, after the build."""

    def test_ci_runs_the_fallback_after_the_build_and_its_tests_everywhere(self):
        root = Path(__file__).resolve().parents[1]
        build = (root / ".github/workflows/datalake-ci.yml").read_text()
        after = build.split("        run: ninja -C build\n", 1)[1].split("      - name:", 2)[1]
        self.assertIn("check_read_planning_ast.py --build build --require", after)
        self.assertIn("READ_PLANNING_BUILD=build", after)
        self.assertIn("- 'scripts/*read_planning*'", build)
        self.assertIn("- 'scripts/requirements-read-planning-ast.txt'", build)
        sentinel = (root / ".github/workflows/docs-sentinel.yml").read_text()
        self.assertIn("-p test_read_planning_ast.py", sentinel)
        # The step must refuse to pass with the bindings unloadable.
        step = sentinel.split("      - name: Check the clang-AST fallback of the read-planning guard\n", 1)[1]
        step = step.split("      - name:", 1)[0]
        self.assertLess(step.index("g.bindings()"), step.index("-p test_read_planning_ast.py"))
        for workflow in (build, sentinel):
            self.assertIn("--require-hashes --only-binary=:all:", workflow)
            self.assertIn("-r scripts/requirements-read-planning-ast.txt", workflow)


class AstSkipTest(unittest.TestCase):
    def test_missing_bindings_are_reported_not_passed(self):
        saved = sys.modules.get("clang.cindex"), sys.modules.get("clang")
        sys.modules["clang"] = None
        sys.modules["clang.cindex"] = None
        try:
            cindex, reason = ast_guard.bindings()
        finally:
            for key, value in zip(("clang.cindex", "clang"), saved):
                if value is None:
                    sys.modules.pop(key, None)
                else:
                    sys.modules[key] = value
        self.assertIsNone(cindex)
        self.assertIn("not installed", reason)


if __name__ == "__main__":
    unittest.main()
