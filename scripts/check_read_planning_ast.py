"""Clang-AST fallback for the read-planning guard (check_read_planning.py).

The lexical guard reads C as text: it runs everywhere, needs no build, and
stays the primary check. Some spellings are undecidable without types and
macros: whether `T (f(...))` is a call or a prototype, which declaration a
name binds to after a typedef or a macro alias, whether a cost reaches a path
through a whole-struct assignment. This check re-states the guard's core rules
on the translation units clang parses with the build's own flags, so those
spellings are decided by C semantics rather than by spelling.

For each face (the guard's ENTRY_POINTS) it fails when:
  - an entry point has no direct call to a model function its translation
    unit declares in read_planning.h (a call through a same-named pointer, a
    prototype or a face-local definition does not count);
  - a model function is renamed at link time by an asm label;
  - a startup_cost or total_cost member is written other than by `=` from the
    same member of a model value: a parameter of type LakehouseReadCost, or a
    local that only `lakehouse_read_cost(...)` ever assigns;
  - a LakehouseReadCost is declared at file scope, built as a compound
    literal, initialized or assigned from anything but `lakehouse_read_cost(...)`,
    written through a member, or exposed by taking its address or a member's address;
  - rows, pages or tuples of a RelOptInfo is written, or a whole Path or
    RelOptInfo is assigned;
  - lakehouse_read_cost is called with anything but `x->rows` and `x->pages`
    of one pointer parameter `x` of its function;
  - create_foreignscan_path is given costs other than the startup_cost and
    total_cost members of one model value.

Only code whose spelling location (macro expansions at their use site) lies
in the face is judged; headers are read for types. A rule this check does
not restate stays with the lexical guard.

Usage: check_read_planning_ast.py --build BUILD_DIR [--require]
BUILD_DIR holds compile_commands.json (meson writes one; run after the build
generates its headers). Without libclang the check reports that it was
skipped and exits 0, unless --require is given.
"""

import argparse
from ctypes import c_uint
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_read_planning import ENTRY_POINTS, LAKE, MODEL  # noqa: E402

COST_FIELDS = ("startup_cost", "total_cost")
INPUT_FIELDS = ("rows", "pages", "tuples")
WHOLE_RECORDS = ("Path", "RelOptInfo")
MODEL_HEADER = "read_planning.h"
COST_TYPE = "LakehouseReadCost"
# CXUnaryOperatorKind in clang-c/Index.h (libclang 18.1.1).
UNARY_ADDRESS_OF = 5
UNARY_DEREFERENCE = 6
UNARY_REAL = 11
UNARY_EXTENSION = 13
UNARY_WRITE_OPS = {1: "++", 2: "--", 3: "++", 4: "--"}
# CXBinaryOperatorKind in the same header: Assign, then the compound writes.
BINARY_ASSIGN = 22
COMPOUND_WRITE_OPS = dict(enumerate(("*=", "/=", "%=", "+=", "-=", "<<=", ">>=", "&=", "^=", "|="), 23))
FOREIGN_PATH = "create_foreignscan_path"
# Flags of GCC's command line that clang's parser rejects or need not see.
DROP_FLAGS = {"-c", "-MD", "-fpch-deps"}
DROP_WITH_VALUE = {"-o", "-MF", "-MQ", "-MT"}


def bindings():
    """clang.cindex, or None with the reason it is unavailable."""
    try:
        import clang.cindex as cindex
    except ImportError as error:
        return None, f"python clang bindings not installed ({error})"
    library = os.environ.get("CLANG_LIBRARY_FILE")
    if library:
        cindex.Config.set_library_file(library)
    try:
        cindex.Index.create()
    except Exception as error:  # the bindings load libclang lazily
        return None, f"libclang not loadable ({error})"
    try:
        unary = cindex.conf.lib.clang_getCursorUnaryOperatorKind
        binary = cindex.conf.lib.clang_getCursorBinaryOperatorKind
    except AttributeError:
        return None, "libclang lacks the cursor operator API (use the pinned libclang)"
    for operator in (unary, binary):
        operator.argtypes = [cindex.Cursor]
        operator.restype = c_uint
    try:
        initializer = cindex.conf.lib.clang_Cursor_getVarDeclInitializer
    except AttributeError:
        return None, "libclang lacks the variable initializer API (use the pinned libclang)"
    initializer.argtypes = [cindex.Cursor]
    initializer.restype = cindex.Cursor
    initializer.errcheck = cindex.Cursor.from_cursor_result
    return cindex, None


def resource_dir():
    """Clang's builtin headers (stddef.h, stdalign.h), which a pip-installed
    libclang does not ship."""
    explicit = os.environ.get("CLANG_RESOURCE_DIR")
    if explicit:
        return explicit
    for compiler in ("clang", "clang-18", "clang-19", "clang-17"):
        if shutil.which(compiler):
            return subprocess.check_output([compiler, "-print-resource-dir"], text=True).strip()
    return None


def compile_args(entry):
    """Parser arguments for one compile_commands.json entry."""
    raw = entry["arguments"][1:] if "arguments" in entry else shlex.split(entry["command"])[1:]
    args, skip = [], False
    for arg in raw:
        if skip:
            skip = False
        elif arg in DROP_WITH_VALUE:
            skip = True
        elif arg in DROP_FLAGS or arg.startswith("-W") or arg == entry["file"]:
            continue
        else:
            args.append(arg)
    resources = resource_dir()
    return args + (["-resource-dir", resources] if resources else []) + ["-w"]


class Face:
    """The rules over one parsed face."""

    def __init__(self, cindex, name, tu, path, directory=None, model_header=None):
        self.ci, self.name, self.tu = cindex, name, tu
        self.directory = directory or os.getcwd()
        self.path = self.real(str(path))
        self.model_header = self.real(model_header or Path(self.path).with_name(MODEL_HEADER))
        self.kind = cindex.CursorKind
        self.problems = []

    # -- cursor helpers -------------------------------------------------

    def real(self, name):
        """A file name as clang reports it, relative to the parse directory."""
        return os.path.realpath(os.path.join(self.directory, name))

    def in_face(self, cursor):
        location = cursor.location
        return location.file is not None and self.real(location.file.name) == self.path

    def where(self, cursor):
        return f"{self.name}:{cursor.location.line}"

    def unwrap(self, cursor):
        """Strip parentheses and implicit conversions, never a written cast."""
        while cursor is not None and cursor.kind in (self.kind.PAREN_EXPR, self.kind.UNEXPOSED_EXPR):
            children = list(cursor.get_children())
            if len(children) != 1:
                break
            cursor = children[0]
        return cursor

    def declared_in_model(self, decl):
        canonical = decl.canonical if decl is not None else None
        location = canonical.location if canonical is not None else None
        return location is not None and location.file is not None and \
            os.path.basename(location.file.name) == MODEL_HEADER

    def record_name(self, type_):
        declaration = type_.get_canonical().get_declaration()
        return declaration.spelling if declaration is not None else ""

    def is_cost_type(self, type_):
        declaration = type_.get_canonical().get_declaration()
        return declaration.spelling == COST_TYPE and self.declared_in_model(declaration)

    def writes(self, root):
        """Yield (target, operator, value, cursor), using the parsed operator
        even when an include fragment or macro supplied its spelling."""
        unary = self.ci.conf.lib.clang_getCursorUnaryOperatorKind
        binary = self.ci.conf.lib.clang_getCursorBinaryOperatorKind
        for cursor in root.walk_preorder():
            kind = cursor.kind
            if kind not in (self.kind.BINARY_OPERATOR, self.kind.COMPOUND_ASSIGNMENT_OPERATOR,
                            self.kind.UNARY_OPERATOR) or not self.in_face(cursor):
                continue
            if kind == self.kind.BINARY_OPERATOR:
                if binary(cursor) != BINARY_ASSIGN:
                    continue
                children = list(cursor.get_children())
                if len(children) == 2:
                    yield children[0], "=", children[1], cursor
            else:
                op = (UNARY_WRITE_OPS.get(unary(cursor)) if kind == self.kind.UNARY_OPERATOR
                      else COMPOUND_WRITE_OPS.get(binary(cursor), "compound"))
                if op:
                    target = next(iter(cursor.get_children()), None)
                    if target is not None:
                        yield target, op, None, cursor

    def member(self, cursor):
        """(field name, record name, base expression) of a member access."""
        target = self.unwrap(cursor)
        if target is None or target.kind != self.kind.MEMBER_REF_EXPR:
            return None
        field = target.referenced
        record = field.semantic_parent.spelling if field is not None and field.semantic_parent else ""
        base = next(iter(target.get_children()), None)
        return target.spelling, record, self.unwrap(base)

    def referenced_variable(self, cursor):
        target = self.unwrap(cursor)
        if target is not None and target.kind == self.kind.DECL_REF_EXPR:
            decl = target.referenced
            if decl is not None and decl.kind in (self.kind.VAR_DECL, self.kind.PARM_DECL):
                return decl
        return None

    def call_target(self, cursor):
        call = self.unwrap(cursor)
        if call is not None and call.kind == self.kind.CALL_EXPR:
            return self.unwrap(next(iter(call.get_children()), None))
        return None

    def named_function(self, target):
        decl = target.referenced if target is not None and target.kind == self.kind.DECL_REF_EXPR else None
        return decl if decl is not None and decl.kind == self.kind.FUNCTION_DECL else None

    def callee(self, cursor):
        """The function a call names directly; None for a pointer call."""
        return self.named_function(self.call_target(cursor))

    def strip_pointer_operators(self, expr):
        unary_kind = self.ci.conf.lib.clang_getCursorUnaryOperatorKind
        expr = self.unwrap(expr)
        while (expr is not None and expr.kind == self.kind.UNARY_OPERATOR
               and unary_kind(expr) in (UNARY_ADDRESS_OF, UNARY_DEREFERENCE)):
            expr = self.unwrap(next(iter(expr.get_children()), None))
        return expr

    def fixed_callee(self, cursor):
        """One fixed function pointer at most; do not infer mutable or external bindings."""
        target = self.strip_pointer_operators(self.call_target(cursor))
        direct = self.named_function(target)
        if direct is not None:
            return direct
        variable = self.referenced_variable(target)
        if variable is None or variable.kind != self.kind.VAR_DECL:
            return None
        definition = variable.get_definition()
        if definition is None or definition.linkage not in (self.ci.LinkageKind.NO_LINKAGE,
                                                            self.ci.LinkageKind.INTERNAL):
            return None
        type_ = definition.type.get_canonical()
        if (type_.kind != self.ci.TypeKind.POINTER or not type_.is_const_qualified()
                or type_.is_volatile_qualified()):
            return None
        initializer = self.ci.conf.lib.clang_Cursor_getVarDeclInitializer(definition)
        return self.named_function(self.strip_pointer_operators(initializer))

    def is_model_call(self, cursor, name=MODEL):
        decl = self.callee(cursor)
        return decl is not None and decl.spelling == name and self.declared_in_model(decl)

    # -- rules ----------------------------------------------------------

    def functions(self):
        return [cursor for cursor in self.tu.cursor.get_children()
                if cursor.kind == self.kind.FUNCTION_DECL and cursor.is_definition() and self.in_face(cursor)]

    def check(self):
        found = {function.spelling: function for function in self.functions()}
        self.check_renames()
        model_record = self.model_cost_record()
        self.check_model_values(found, model_record)
        self.check_model_addresses(model_record)
        for function in found.values():
            self.check_writes(function)
            self.check_model_calls(function)
            self.check_foreign_paths(function)
        for entry, calls in ENTRY_POINTS[self.name].items():
            if entry not in found:
                self.problems.append(f"{self.name}: entry point {entry} not found")
                continue
            for call in calls:
                if not any(self.is_model_call(cursor, call) for cursor in found[entry].walk_preorder()
                           if cursor.kind == self.kind.CALL_EXPR):
                    self.problems.append(f"{self.name}: {entry} does not call {call} "
                                         f"({MODEL_HEADER}) [ast]")
        return self.problems

    def check_renames(self):
        models = {call for calls in ENTRY_POINTS[self.name].values() for call in calls}
        for cursor in self.tu.cursor.walk_preorder():
            if cursor.kind == self.kind.FUNCTION_DECL and cursor.spelling in models and any(
                    child.kind == self.kind.ASM_LABEL_ATTR for child in cursor.get_children()):
                self.problems.append(f"{self.where(cursor)}: {cursor.spelling} is renamed at link "
                                     f"time by an asm label [ast]")

    def model_value(self, decl, function):
        """A LakehouseReadCost parameter of `function`, or a local of it that
        only the model assigns (checked in check_model_values)."""
        if decl is None or not self.is_cost_type(decl.type):
            return False
        return decl.semantic_parent is not None and decl.semantic_parent == function

    def check_model_values(self, found, model_record):
        for value in self.tu.cursor.walk_preorder():
            if value.kind not in (self.kind.COMPOUND_LITERAL_EXPR, self.kind.VAR_DECL) or not self.in_face(value):
                continue
            if value.kind == self.kind.COMPOUND_LITERAL_EXPR:
                if (model_record is not None
                        and value.type.get_canonical().get_declaration().canonical == model_record):
                    self.problems.append(f"{self.where(value)}: constructs a {COST_TYPE} compound literal [ast]")
                continue
            if not self.is_cost_type(value.type):
                continue
            parent = value.semantic_parent
            if parent is None or parent.kind != self.kind.FUNCTION_DECL:
                self.problems.append(f"{self.where(value)}: declares {COST_TYPE} {value.spelling} "
                                     f"outside a function [ast]")
                continue
            init = [child for child in value.get_children() if child.kind != self.kind.TYPE_REF]
            if init and not self.is_model_call(init[-1]):
                self.problems.append(f"{self.where(value)}: initializes {value.spelling} from "
                                     f"something other than {MODEL}(...) [ast]")
        for function in found.values():
            for target, op, value, cursor in self.writes(function):
                variable = self.referenced_variable(target)
                if variable is not None and self.is_cost_type(variable.type):
                    if op != "=" or not self.is_model_call(value):
                        self.problems.append(f"{self.where(cursor)}: writes {variable.spelling} "
                                             f"('{op}'), and a {COST_TYPE} is assigned only by "
                                             f"= {MODEL}(...) [ast]")
                member = self.member(target)
                if member and member[1] == COST_TYPE:
                    self.problems.append(f"{self.where(cursor)}: writes member {member[0]} of a "
                                         f"{COST_TYPE} [ast]")

    def model_cost_record(self):
        # The typedef in the actual model header fixes the record identity
        # even if its first tag declaration was in another file.
        for cursor in self.tu.cursor.get_children():
            if cursor.kind == self.kind.TYPEDEF_DECL and cursor.spelling == COST_TYPE:
                location = cursor.location.file
                if location is not None and self.real(location.name) == self.model_header:
                    return cursor.underlying_typedef_type.get_canonical().get_declaration().canonical
        return None

    def choose_expr_values(self, cursor):
        """Clang exposes GNU choose expressions without a distinct cursor kind."""
        if cursor.kind != self.kind.UNEXPOSED_EXPR:
            return ()
        children = list(cursor.get_children())
        if len(children) != 3 or not all(child.kind.is_expression() for child in children):
            return ()
        tokens = (token.spelling for token in cursor.get_tokens() if token.kind != self.ci.TokenKind.COMMENT)
        if next(tokens, None) != '__builtin_choose_expr' or next(tokens, None) != '(':
            return ()
        depth = 1
        for token in tokens:
            if token == '(':
                depth += 1
            elif token == ')':
                depth -= 1
                if depth == 0:
                    return children[1:] if next(tokens, None) is None else ()
        return ()

    def address_operands(self, cursor, unary_kind):
        """Yield possible addressed lvalues; leave unproved wrappers opaque."""
        pending = [next(iter(cursor.get_children()), None)]
        while pending:
            operand = self.unwrap(pending.pop())
            if (operand is not None and operand.kind == self.kind.UNARY_OPERATOR
                    and unary_kind(operand) in (UNARY_REAL, UNARY_EXTENSION)):
                # In a valid address expression __real__ preserves the
                # underlying lvalue (the model's Cost is a real scalar).
                pending.append(next(iter(operand.get_children()), None))
                continue
            if operand is not None and operand.kind == self.kind.GENERIC_SELECTION_EXPR:
                children = list(operand.get_children())
                # libclang exposes associations, not the selected index. A
                # valid expression with only one association must select it.
                if len(children) == 2 and children[1].kind.is_expression():
                    pending.append(children[1])
                    continue
            if operand is not None and (choices := self.choose_expr_values(operand)):
                pending.extend(choices)
                continue
            yield operand

    def model_address_name(self, operand, model_record):
        variable = self.referenced_variable(operand)
        if variable is not None and variable.type.get_canonical().get_declaration().canonical == model_record:
            return f"{variable.spelling}, a {COST_TYPE}"
        if operand is not None and operand.kind == self.kind.MEMBER_REF_EXPR:
            field = operand.referenced
            record = field.semantic_parent if field is not None else None
            if record is not None and record.canonical == model_record:
                return f"member {field.spelling} of a {COST_TYPE}"
        return None

    def check_model_addresses(self, model_record):
        if model_record is None:
            return
        unary_kind = self.ci.conf.lib.clang_getCursorUnaryOperatorKind
        for cursor in self.tu.cursor.walk_preorder():
            if (cursor.kind != self.kind.UNARY_OPERATOR or not self.in_face(cursor)
                    or unary_kind(cursor) != UNARY_ADDRESS_OF):
                continue
            names = {self.model_address_name(operand, model_record)
                     for operand in self.address_operands(cursor, unary_kind)}
            if names and None not in names:
                # A choice is a violation only when every exposed arm is one.
                name = names.pop() if len(names) == 1 else f"a {COST_TYPE} value or member"
                self.problems.append(f"{self.where(cursor)}: takes the address of {name} [ast]")

    def check_writes(self, function):
        for target, op, value, cursor in self.writes(function):
            member = self.member(target)
            if member and member[0] in COST_FIELDS and member[1] != COST_TYPE:
                if op != "=":
                    self.problems.append(f"{self.where(cursor)}: changes {member[0]} with '{op}' [ast]")
                elif not self.is_model_member(value, member[0], function):
                    self.problems.append(f"{self.where(cursor)}: sets {member[0]} from a value that "
                                         f"is not the same member of a model cost [ast]")
            if member and member[0] in INPUT_FIELDS and member[1] == "RelOptInfo":
                self.problems.append(f"{self.where(cursor)}: writes {member[0]} of a RelOptInfo, "
                                     f"an input of {MODEL} [ast]")
            whole = self.record_name(self.unwrap(target).type) if self.unwrap(target) else ""
            if op == "=" and whole in WHOLE_RECORDS:
                self.problems.append(f"{self.where(cursor)}: assigns a whole {whole}, which sets "
                                     f"its costs or the model's inputs unnamed [ast]")

    def is_model_member(self, value, field, function):
        member = self.member(value)
        if not member or member[0] != field:
            return False
        return self.model_value(self.referenced_variable(member[2]), function)

    def check_model_calls(self, function):
        parameters = {cursor.hash for cursor in function.get_children() if cursor.kind == self.kind.PARM_DECL}
        for cursor in function.walk_preorder():
            if not (cursor.kind == self.kind.CALL_EXPR and self.in_face(cursor) and self.is_model_call(cursor)):
                continue
            args = list(cursor.get_arguments())
            members = [self.member(arg) for arg in args]
            bases = [self.referenced_variable(member[2]) if member else None for member in members]
            ok = (len(args) == 2 and all(members) and [member[0] for member in members] == ["rows", "pages"]
                  and all(base is not None and base.hash in parameters for base in bases)
                  and bases[0] == bases[1])
            if not ok:
                self.problems.append(f"{self.where(cursor)}: calls {MODEL} with something other than "
                                     f"x->rows and x->pages of one parameter x [ast]")

    def check_foreign_paths(self, function):
        for cursor in function.walk_preorder():
            if cursor.kind != self.kind.CALL_EXPR or not self.in_face(cursor):
                continue
            decl = self.fixed_callee(cursor)
            if decl is None or decl.spelling != FOREIGN_PATH:
                continue
            args = list(cursor.get_arguments())
            members = [self.member(arg) for arg in args[5:7]]
            values = [self.referenced_variable(member[2]) if member else None for member in members]
            ok = (len(members) == 2 and all(members) and [m[0] for m in members] == list(COST_FIELDS)
                  and values[0] == values[1] and self.model_value(values[0], function))
            if not ok:
                self.problems.append(f"{self.where(cursor)}: passes {FOREIGN_PATH} costs that are "
                                     f"not one model cost's members [ast]")


def check_source(cindex, name, path, args, directory=None, *, model_header=None):
    """Problems for one face, parsed with `args` from `directory`."""
    previous = os.getcwd()
    try:
        if directory:
            os.chdir(directory)
        tu = cindex.Index.create().parse(str(path), args=args)
    finally:
        os.chdir(previous)
    errors = [d for d in tu.diagnostics if d.severity >= cindex.Diagnostic.Error]
    if errors:
        return [f"{name}: clang cannot parse it: {errors[0].spelling} "
                f"(line {errors[0].location.line}) [ast]"]
    return Face(cindex, name, tu, path, directory, model_header).check()


def check_build(cindex, root, build):
    entries = json.loads((build / "compile_commands.json").read_text())
    problems = []
    for name in ENTRY_POINTS:
        wanted = (root / LAKE / name).resolve()
        entry = next((e for e in entries
                      if (Path(e["directory"]) / e["file"]).resolve() == wanted), None)
        if entry is None:
            problems.append(f"{name}: not in {build}/compile_commands.json [ast]")
            continue
        problems += check_source(cindex, name, wanted, compile_args(entry), entry["directory"])
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--build", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--require", action="store_true",
                        help="fail instead of skipping when libclang is unavailable")
    args = parser.parse_args()
    cindex, reason = bindings()
    if cindex is None:
        print(f"read planning (ast): skipped: {reason}")
        return 1 if args.require else 0
    problems = check_build(cindex, args.root.resolve(), args.build.resolve())
    for problem in problems:
        print(problem)
    if problems:
        return 1
    print(f"read planning (ast): {len(ENTRY_POINTS)} faces checked against clang's AST")
    return 0


if __name__ == "__main__":
    sys.exit(main())
