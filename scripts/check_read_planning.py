"""Keep the lakehouse read-planning model in one place (read_planning.h).

Both faces of a lakehouse table, the foreign table (fdw_plan.c) and the
managed table (managed_scan.c), must size and cost a read through the shared
model, so that the same snapshot read gets the same plan on either face.

What this check is: a lexical tripwire over the C sources of the lakehouse
directory. It reads the top-level .c and .h files as text (it does not compile
them), ignores comments and literals, and refuses rather than models: it does
not evaluate conditions, follow control flow or infer types. It reads the text
as C does before it tokenizes, with every backslash-newline removed, so a name
or an operator is whole wherever its line was broken. It fails when:

  - a face, or any lakehouse header, names a core cost setting (seq_page_cost,
    cpu_tuple_cost, ...) or a core coster, called or not. A name is found
    wherever its parenthesis lies, and an address taken is not a call. The
    costers are the cost_*, initial_cost_* and final_cost_* functions declared
    in core's src/include/optimizer/cost.h, so the list follows the tree;
  - a face calls a core path constructor (create_seqscan_path(),
    create_tidscan_path(), ...) other than the two it may, or names one
    without calling it. The constructors are the create_*_path functions
    declared in core's src/include/optimizer/pathnode.h, so a face's own
    helper is not one. The two a face may call have their own rules:
    create_foreignscan_path must be given cost.startup_cost and
    cost.total_cost, and create_foreign_upper_path, the count path's flat
    cost, exactly the pair registered in FLAT_PATH_COSTS;
  - any lakehouse file defines a macro whose body names a cost member
    (startup_cost, total_cost), a core cost setting, a core coster or a core
    path constructor, calls a core path constructor, is just a cost name,
    pastes tokens (`##`) or assigns a path cost; no macro is named like
    anything the model's header declares (`lakehouse_read_cost`,
    `lakehouse_plan_rows_max`, `LakehouseReadCost`, ...), since a use of that
    name would then not reach the model, and no lakehouse file renames a
    symbol at link time (an asm label on a declarator, a redefine_extname
    pragma) for the same reason. A _Pragma operator, a macro naming asm and
    an #embed directive are refused outright: each could rename a symbol or
    put tokens the guard does not read inside a statement; and, in a face or a lakehouse header,
    a macro that takes parameters contains any assignment or an increment. A
    macro is found with `#` or its digraph `%:`, wherever in the file it is
    defined;
  - a name is written with a universal character name, or a trigraph sequence
    appears, in any lakehouse file: neither reads as the character it would
    be to a compiler told to read it. A raw string literal or a digit
    separator is refused the same way: C11 and C23 tokenize each differently;
  - a cost member's name is passed as an argument, in a face, a lakehouse
    header or another lakehouse source (how a setter macro could be given
    one);
  - a face writes a member named startup_cost or total_cost, through `->` or
    `.`, in any way other than a plain `=` from the same member of a
    LakehouseReadCost its function takes from the model. `*=`, `+=` and `++`
    count as writes. Every member of those names is held to this, whatever
    holds it: a face names its own bookkeeping members otherwise;
  - a face writes a LakehouseReadCost: a variable of that type is assigned
    only by `= lakehouse_read_cost(...)`. The type is named directly, never
    hidden behind an alias or an array. Its members are never assigned, it
    is never initialized from anything else, no compound literal of the type
    exists, each declaration of the type declares one variable, and none is
    declared outside a function. The rule follows declarations of the type,
    so a local named `cost` of another type is not touched. Every lakehouse
    source and header but the model's own file, read_planning.c, which makes
    the value, is held to the same rule;
  - a face adjusts the model's inputs: it calls lakehouse_read_cost with
    anything but `x->rows` and `x->pages` of one `x` that is a pointer
    parameter of its function, or it writes `x->rows`, `x->pages` or
    `x->tuples` of such an `x` anywhere in the file. It passes
    lakehouse_read_cost_partial a cost that is not a LakehouseReadCost of
    its function, or writes a LakehousePartialShape (only
    lakehouse_read_partial_shape fills one). A path's own `rows` is not an
    input;
  - a face's entry point stops naming the model's calls in its own body (a
    call in another function does not count).
    lakehouse_GetForeignRelSize and
    lakehouse_managed_rel_size must call lakehouse_read_size;
    lakehouse_GetForeignPaths and lakehouse_managed_set_rel_pathlist must
    call lakehouse_read_cost, lakehouse_read_partial_shape and
    lakehouse_read_cost_partial; lakehouse_managed_price_plain_reads must
    call lakehouse_read_cost;
  - a lakehouse header writes a cost member, names a core path constructor
    or holds a model value, in an inline function or anywhere else;
  - any other lakehouse source prices something (names a cost setting, a
    core coster or a core path constructor, or writes a member named
    startup_cost or total_cost) outside a function listed in
    PRICES_OTHER_WORK, or uses a cost token a listed function is not
    allowed, or at file scope. Each listed function's allowed tokens must
    all still be used, so the registry stays exact;
  - an include's path, read from the lakehouse directory, names a file that
    is not one of the directory's top-level .c and .h files (one below the
    top level, one reached through a symlink, one outside the directory by a
    relative path): only those files are read; or read_planning.c or
    read_planning.h includes
    a face's file, directly or through other lakehouse files, by any path
    (`"lakehouse_fdw.h"`, `"./lakehouse_fdw.h"`, `<...>`); or any lakehouse
    file includes something the guard cannot read as a quoted or bracketed
    name, such as a macro (a trailing comment is not part of the name). The
    dependencies point from the faces to the model, never back.

What it is not: a proof. Text that is never compiled or never run is read as
live: a call inside `#if 0`, `if (0)`, `sizeof(...)` or after an early return
satisfies an entry point, and pricing there is refused like any other. Out of
its reach, and for code review:
  - a pointer or memcpy to a cost or to the model's inputs (a data pointer:
    a function's address is its name, and is refused), or an assignment of a
    whole Path or RelOptInfo, which writes its cost or input members without
    naming them;
  - which relation a model value was computed for: a cost is followed by its
    name and its members only, so a path can be given the model's cost of
    another relation;
  - an input changed in another file;
  - a name built at run time, or supplied by another module;
  - code in a file it does not read: anything but the lakehouse directory's
    top-level .c and .h files, so a core header (an edit to which the core
    allowlist guards separately) or a system header. An include's path is
    read from the lakehouse directory; the guard does not run the compiler's
    include search or resolve a literal `include_next` dependency. It consults
    the checked-in core include root for the fork, not arbitrary ancestor
    directories. Stock searches the lakehouse directory separately. For model tags only, literal local
    includes can establish that a tag was already declared; this does not
    bring the imported code under the cost rules;
  - the synthetic spellings recorded as deferred in read_planning_tiles/ and
    tracked in #443. The rules above are lexical, not a C compiler. Each
    deferred case is pinned to its known result, so CI fails if one changes
    or a new one appears without review (RULES.md section 5).
    check_read_planning_ast.py, run by datalake-ci after the build, re-checks
    the call, write and value rules against clang's AST, which decides
    those spellings among them.

It finds a function by PostgreSQL's layout (at the top level, the name at the
start of a line, the brace after the parameters), which the pre-commit
pgindent check enforces. The model's own file, read_planning.c, is held to
the macro, name-shape and include rules only: the model itself names
cpu_operator_cost. The behavioural proof of the model is in the tests:
managed_fdw_parity (regress) and read-planning-check.py (CI) hold both faces
to the model's numbers.
"""

import argparse
import bisect
from collections import deque
import os
from pathlib import Path
import re
import sys


REPO = Path(__file__).resolve().parents[1]
LAKE = Path("src/backend/access/lakehouse")
COST_HEADER = Path("src/include/optimizer/cost.h")
PATH_HEADER = Path("src/include/optimizer/pathnode.h")
SHARED = ("read_planning.c", "read_planning.h")
FACE_HEADERS = ("lakehouse_fdw.h", "lakehouse_tableam.h")
MODEL = "lakehouse_read_cost"
COST_FIELDS = ("startup_cost", "total_cost")
PRICE_SOURCE = re.compile(r"(\w+)\s*\.\s*(startup_cost|total_cost)")


def _core_coster_names():
    """The costers core declares in its cost header."""
    try:
        text = (REPO / COST_HEADER).read_text()
    except OSError:
        text = ""
    names = sorted(set(re.findall(
        r"^\s*extern\s+[A-Za-z_][\w \t]*?"
        r"\b((?:cost|initial_cost|final_cost)_[a-z_0-9]+)\s*\(", text, re.M)))
    if len(names) < 20:
        raise SystemExit(f"check_read_planning: cannot read core's costers from {COST_HEADER}")
    return names


def _core_constructor_names():
    """The path constructors core declares in its pathnode header."""
    try:
        text = (REPO / PATH_HEADER).read_text()
    except OSError:
        text = ""
    names = sorted(set(re.findall(
        r"^\s*extern\s+[A-Za-z_][\w \t]*?\**\s*\b(create_[a-z_0-9]+_path)\s*\(", text, re.M)))
    if len(names) < 20 or "create_foreignscan_path" not in names:
        raise SystemExit(f"check_read_planning: cannot read core's path constructors from "
                         f"{PATH_HEADER}")
    return names


# Core's names, each wherever it is written and whatever follows it: a call's
# parenthesis may lie on another line, and an address taken or an alias is the
# name without one. Whether a name is called is decided where it is found.
CORE_COST_NAMES = re.compile(r"\b(" + "|".join(_core_coster_names()) + r")\b")
PATH_CONSTRUCTOR_NAMES = re.compile(r"\b(" + "|".join(_core_constructor_names()) + r")\b")


# Per face: the functions that must go through the model, and the model calls
# each must make.
ENTRY_POINTS = {
    "fdw_plan.c": {
        "lakehouse_GetForeignRelSize": ("lakehouse_read_size",),
        "lakehouse_GetForeignPaths": (
            MODEL,
            "lakehouse_read_partial_shape",
            "lakehouse_read_cost_partial",
        ),
    },
    "managed_scan.c": {
        "lakehouse_managed_rel_size": ("lakehouse_read_size",),
        "lakehouse_managed_set_rel_pathlist": (
            MODEL,
            "lakehouse_read_partial_shape",
            "lakehouse_read_cost_partial",
        ),
        "lakehouse_managed_price_plain_reads": (MODEL,),
    },
}
FACES = tuple(ENTRY_POINTS)

# The one path cost a face sets without the model: the count path's flat cost
# (startup, total), for the manifest sum a trivial count(*) reads. Change the
# pair here, on purpose, with the code.
FLAT_PATH_COSTS = {
    ("fdw_plan.c", "create_foreign_upper_path"): ("0.0", "10.0"),
}

# Functions outside the faces that price work which is not a read of a
# lakehouse relation, and the cost tokens each may use. Each was reviewed;
# add one only with the same care. A token is a cost setting's name, a core
# coster's name, a core path constructor's name, or "path cost write".
PRICES_OTHER_WORK = {
    ("fdw_aggregate.c", "lakehouse_add_metadata_aggregate_path"): (
        "half of core's own aggregate path, which it carries as its fallback: the read "
        "below is priced with lakehouse_read_cost",
        ("create_foreign_upper_path",)),
    ("grouped_membership.c", "lakehouse_estimate_group_paths"): (
        "a grouping path's projection cost over its estimated rows",
        ("path cost write",)),
    ("grouped_membership.c", "prefer_grouping"): (
        "the producer's comparisons and output, beside the read it prices with "
        "lakehouse_read_cost",
        ("cpu_operator_cost", "cpu_tuple_cost")),
    ("grouped_membership.c", "self_hash_input_cost"): (
        "a serial self-join's hash-input work: core's initial_cost_hashjoin with zero "
        "source costs, the caller charging the read with lakehouse_read_cost and the "
        "residual test separately",
        ("initial_cost_hashjoin",)),
    ("managed_cursor.c", "managed_cursor_pathlist"): (
        "a SCROLL cursor's copy of the rows, a Material node that core prices above "
        "the plain scan and its cost from lakehouse_read_cost",
        ("create_material_path",)),
    ("planner_rewrites.c", "cte_work_cost"): (
        "a CTE's sort and spool, including speculative sequential spool rereads",
        ("cost_sort", "cost_material", "cpu_tuple_cost", "seq_page_cost")),
}

COST_PARAMETERS = re.compile(
    r"\b(seq_page_cost|random_page_cost|cpu_tuple_cost|cpu_index_tuple_cost|"
    r"cpu_operator_cost|parallel_tuple_cost|parallel_setup_cost|"
    r"recursive_worktable_factor|disable_cost)\b"
)
COMPOUND_OPERATOR = r"(?:<<|>>|[-+*/%&|^])"
ASSIGNMENT = rf"{COMPOUND_OPERATOR}?=(?!=)"
# A write to a member named startup_cost or total_cost, through -> or '.'.
COST_WRITE = re.compile(
    r"(?=(?:->\s*|\.\s*)(startup_cost|total_cost)\b(?:\s*\))*\s*"
    rf"(?:({ASSIGNMENT})\s*([^;]*);?|(\+\+|--)))", re.S)
PREFIX_RECEIVER = r"[^\W\d]\w*(?:\s*\(\s*\)|\s*\))*"
PREFIX_NESTED = re.compile(r"\[|(?<=\w)\s*\(")
PREFIX_COST_WRITE = re.compile(
    rf"(\+\+|--)[\s(*]*{PREFIX_RECEIVER}(?:\s*(?:->|\.)\s*{PREFIX_RECEIVER})*?"
    r"\s*(?:->|\.)\s*(startup_cost|total_cost)\b")
QUALIFIER_WORD = r"(?:const|volatile|restrict|_Atomic)\b"
TYPE_QUALIFIER = rf"(?:{QUALIFIER_WORD}\s*)*"
READ_COST_NAME = 'LakehouseReadCost'
READ_COST_TYPE = rf"\b(?:struct\s+)?{READ_COST_NAME}\b"
READ_COST_TOKEN = re.compile(rf"\b{READ_COST_NAME}\b")
# C11 Annex D.1 (WG14 N1570), BMP identifier continuation ranges. D.2
# restricts only initial characters, not a character bordering a type name.
C11_IDENTIFIER_BMP = (
    (0x00A8, 0x00A8), (0x00AA, 0x00AA), (0x00AD, 0x00AD), (0x00AF, 0x00AF),
    (0x00B2, 0x00B5), (0x00B7, 0x00BA), (0x00BC, 0x00BE), (0x00C0, 0x00D6),
    (0x00D8, 0x00F6), (0x00F8, 0x00FF), (0x0100, 0x167F), (0x1681, 0x180D),
    (0x180F, 0x1FFF), (0x200B, 0x200D), (0x202A, 0x202E), (0x203F, 0x2040),
    (0x2054, 0x2054), (0x2060, 0x206F), (0x2070, 0x218F), (0x2460, 0x24FF),
    (0x2776, 0x2793), (0x2C00, 0x2DFF), (0x2E80, 0x2FFF), (0x3004, 0x3007),
    (0x3021, 0x302F), (0x3031, 0x303F), (0x3040, 0xD7FF), (0xF900, 0xFD3D),
    (0xFD40, 0xFDCF), (0xFDF0, 0xFE44), (0xFE47, 0xFFFD),
)
AGGREGATE_BODY = re.compile(r"\b(?:struct|union)(?:\s+[^\W\d]\w*)?\s*\{")
READ_COST_DECLARATOR = rf"{READ_COST_TYPE}\s*{TYPE_QUALIFIER}(?:\(\s*)*(?!{QUALIFIER_WORD})(\w+)(?:\s*\))*"
READ_COST_DECL = re.compile(READ_COST_DECLARATOR)
MODEL_SCOPE = re.compile(READ_COST_DECLARATOR + rf'|(?P<record>{AGGREGATE_BODY.pattern})'
                         + rf'|\b(?:struct|union)\s+\w+\s+{TYPE_QUALIFIER}(?P<object>\w+)\b|[{{}}]')
SHAPE_DECL = re.compile(rf"\bLakehousePartialShape\b\s*{TYPE_QUALIFIER}(?:\(\s*)*(\**)[\s(]*{TYPE_QUALIFIER}(\w+)")
PARTIAL_COST = "lakehouse_read_cost_partial"
PARTIAL_SHAPE = "lakehouse_read_partial_shape"
COST_INITIALIZER = re.compile(READ_COST_DECLARATOR + r"(?:\s*\[[^\]]*\])*\s*=(?!=)")
COMPOUND_LITERAL = re.compile(
    rf"\(\s*{TYPE_QUALIFIER}{READ_COST_TYPE}\s*{TYPE_QUALIFIER}(?:\[[^\]]*\]\s*)*\)\s*\{{")
MODEL_CALL = re.compile(r"\s*" + MODEL + r"\s*\(")
RESULT_MEMBER = re.compile(r"\s*\.")
# A directive starts with `#`, its digraph `%:` or its trigraph `??=`.
DIRECTIVE_MARK = r"(?:#|%:|\?\?=)"
DIRECTIVE_START = r"^[^\S\n]*(?P<mark>" + DIRECTIVE_MARK + r")[^\S\n]*"
MACRO = re.compile(DIRECTIVE_START + r"define\b[^\n]*", re.M)
ALIAS = re.compile(r"[\s()\d]*(?:startup_cost|total_cost|cost)[\s()]*")
COST_MEMBER = re.compile(r"\b(startup_cost|total_cost)\b")
PLAIN_ASSIGNMENT = re.compile(r"(?<![=!<>+\-*/%&|^])=(?!=)")
HEADER_KEYWORD = r"(?:include(?:_next)?|import)\b"
DIRECTIVE = re.compile(DIRECTIVE_START + r"[^\n]*", re.M)
# Every directive line but an include or a macro definition contributes no
# text to the statement around it: conditionals (C23 #elifdef/#elifndef too),
# #warning, #ident, #line, #pragma, a null directive. An include's text is
# not known here; the macro rules read #define and #undef lines themselves,
# and #embed, whose bytes the guard does not read, is refused.
CONDITIONAL_LINE = re.compile(DIRECTIVE_START + r"(?!" + HEADER_KEYWORD + r"|(?:define|undef|embed)\b)[^\n]*", re.M)
INCLUDE = re.compile(DIRECTIVE_START + r"(?P<keyword>" + HEADER_KEYWORD + r")", re.M)
# A backslash-newline is a splice to C, which deletes it before tokenizing:
# in a name, in an operator, between a macro's lines. The text is read with
# every splice removed before any rule runs, so no rule has to know of one.
# GCC and Clang also splice horizontal whitespace after the backslash.
SPLICE = re.compile(r"\\[ \t\v\f]*\n")
# A name written with a universal character name does not read as the name it
# is, and a trigraph sequence is another character to a compiler told to read
# it (C23 removed trigraphs).
ENCODED_NAME = re.compile(r"\\u[0-9a-fA-F]{4}|\\U[0-9a-fA-F]{8}")
TRIGRAPH = re.compile(r"\?\?[-=/'()<>!|]")
# A cost member's name as an argument: how a setter macro that assigns
# through a parameter could be given one.
# The delimiters are looked around, not consumed, so two adjacent arguments
# of those names are two findings.
COST_MEMBER_ARGUMENT = re.compile(r"(?<=[(,])\s*(startup_cost|total_cost)\s*(?=[,)])")
# Comments are whitespace around a header-name token, not inside it.
# Stop at the first closing delimiter even if the rest of the line fails.
INCLUDE_SPACE = r"(?:[^\S\n]|/\*(?:[^*]|\*(?!/))*\*/)*"
HEADER_NAME = r'(?:"([^"\n]+)"|<([^>\n]+)>)'
HEADER_DIRECTIVE = re.compile(DIRECTIVE_MARK + INCLUDE_SPACE + r"(?P<keyword>" + HEADER_KEYWORD + r")", re.S)
HEADER_OPERAND = re.compile(INCLUDE_SPACE + HEADER_NAME, re.S)
CONDITIONAL_DIRECTIVE = re.compile(DIRECTIVE_MARK + INCLUDE_SPACE + r"(?:if|elif)\b", re.S)
HAS_INCLUDE = r"\b__has_(?:include(?:_next)?|embed)\b"
HEADER_PROBE = re.compile(HAS_INCLUDE + INCLUDE_SPACE + r"\(" + INCLUDE_SPACE
                          + HEADER_NAME + INCLUDE_SPACE + r"\)", re.S)
INCLUDED = re.compile(HEADER_OPERAND.pattern + INCLUDE_SPACE + r"(?://[^\n]*)?(?=\n|$)", re.S)
TOKEN = re.compile(
    r'(?P<comment>//[^\n]*|/\*.*?\*/)|(?P<marker>' + DIRECTIVE_MARK
    + r')|(?P<probe>' + HAS_INCLUDE + r')'
    # A GNU raw string ends only at )delimiter"; a C23 digit separator is part
    # of a pp-number. Neither reads so under C11/C17, so dialect_tokens refuses
    # both; this reading only keeps the rest of the file in step.
    + r'|(?P<raw>(?<![\w$])(?:u8|[uUL])?R"(?P<delim>[^ ()\\\t\n"]{0,16})\(.*?\)(?P=delim)")'
    + r"|(?P<number>(?<![\w$])\.?\d(?:[eEpP][+-]|'(?=\w)|[\w.])*)"
    + r'|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'',
    re.DOTALL,
)
# A function definition: the name, at the start of its line or after its
# return type on the same line, then the parameters, then the brace.
DEFINITION = re.compile(r"(?m)^[ \t]*(?:[A-Za-z_][\w \t]*?[\* \t]+)?([A-Za-z_]\w*)[ \t]*\(")
NOT_FUNCTIONS = {"if", "while", "for", "switch", "return", "sizeof", "else", "do", "case"}


def code_only(text):
    """Mask comments and literals, preserving physical source coordinates.

    Block comments are whitespace on the logical line, even when they span
    physical lines. Header-name tokens are recognized only in directives.
    """
    chunks, start, at_line_start, conditional = [], 0, True, False
    while token := TOKEN.search(text, start):
        before = text[start:token.start()]
        chunks.append(before)
        _, newline, tail = before.rpartition("\n")
        at_line_start = (bool(newline) or at_line_start) and not tail.strip()
        conditional = conditional and not newline
        start = token.end()
        if token.group("comment"):
            chunks.append(" " * len(token.group()))
            continue
        if token.group("number"):
            chunks.append(token.group().replace("'", " "))
            at_line_start = False
            continue
        if token.group("raw"):
            chunks.append("@" + re.sub(r"[^\n]", " ", token.group()[1:]))
            at_line_start = False
            continue
        if token.group("marker"):
            if at_line_start:
                conditional = bool(CONDITIONAL_DIRECTIVE.match(text, token.start()))
            header = HEADER_DIRECTIVE.match(text, token.start()) if at_line_start else None
            operand = HEADER_OPERAND.match(text, header.end()) if header else None
            if operand:
                gap = header.start("keyword") - start
                chunks.append(token.group() + " " * gap + header.group("keyword")
                              + " " * (operand.end() - header.end()))
                start = operand.end()
            else:
                chunks.append(token.group())
        elif token.group("probe"):
            probe = HEADER_PROBE.match(text, token.start()) if conditional else None
            if probe and whole_identifier(text, token):
                start = probe.end()
                chunks.append(" " * (start - token.start()))
            else:
                chunks.append(token.group())
        else:
            # A literal is still a preprocessing token: keep its place so
            # a later '#' cannot become the first token on this line.
            chunks.append("@" + " " * (len(token.group()) - 1))
        at_line_start = False
    chunks.append(text[start:])
    spellings = {"<:": "[ ", ":>": " ]", "<%": "{ ", "%>": " }", "%:%:": "%:%:"}
    masked = re.sub(r"%:%:|<:|:>|<%|%>", lambda token: spellings[token.group()], "".join(chunks))
    code = Spliced(masked)
    code.cuts = getattr(text, "cuts", ())
    code.removed = getattr(text, "removed", (0,))
    code.newlines = tuple(found.start() for found in re.finditer("\n", text))
    return code


def blank(text, start, end):
    return text[:start] + re.sub(r"[^\n]", " ", text[start:end]) + text[end:]


class Spliced(str):
    """Text with every splice removed. `cuts` are the offsets, in this text,
    at which a newline was taken out with its backslash: what follows there
    is on the next line of the file."""
    cuts = ()
    removed = (0,)
    newlines = None


def splice(code):
    """`code` as C reads it once phase 2 has run: every backslash-newline
    removed, wherever it fell."""
    if not SPLICE.search(code):
        return code
    out, cuts, removed, at = [], [], [0], 0
    for found in SPLICE.finditer(code):
        out.append(code[at:found.start()])
        cuts.append(found.start() - removed[-1])
        removed.append(removed[-1] + len(found.group()))
        at = found.end()
    out.append(code[at:])
    spliced = Spliced("".join(out))
    spliced.cuts = tuple(cuts)
    spliced.removed = tuple(removed)
    return spliced


def line_of(code, offset):
    """The line of `offset` in the file: a splice takes a newline out of the
    text, not out of the file."""
    newlines = getattr(code, "newlines", None)
    physical = code.count("\n", 0, offset) if newlines is None else bisect.bisect_left(newlines, offset)
    return physical + bisect.bisect_right(getattr(code, "cuts", ()), offset) + 1


def raw_of(code, offset):
    """`offset`, a position in the spliced `code`, as the position of the same
    character in the file's text, accounting for variable-width splices."""
    count = bisect.bisect_right(getattr(code, "cuts", ()), offset)
    return offset + getattr(code, "removed", (0,))[count]


def matching(code, start, opener, closer):
    """Offset just past the bracket that closes the one at start."""
    depth = 0
    for index in range(start, len(code)):
        if code[index] == opener:
            depth += 1
        elif code[index] == closer:
            depth -= 1
            if depth == 0:
                return index + 1
    return len(code)


def functions(code):
    """Function definitions in PostgreSQL layout:
    name -> (start, end, params, body start, body).  `start`..`end` covers the
    definition from its name to its closing brace."""
    code = DIRECTIVE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), code)
    found = {}
    depth, counted = 0, 0
    for match in DEFINITION.finditer(code):
        depth += code.count("{", counted, match.start()) - code.count("}", counted, match.start())
        counted = match.start()
        name = match.group(1)
        if depth != 0 or name in NOT_FUNCTIONS:
            continue						# inside a body: a statement, not a definition
        params_end = matching(code, match.end() - 1, "(", ")")
        body_start = params_end + (len(code[params_end:]) - len(code[params_end:].lstrip()))
        if not code[body_start:].startswith("{"):
            continue
        body_end = matching(code, body_start, "{", "}")
        found[name] = (match.start(), body_end, code[match.end():params_end - 1],
                       body_start, code[body_start:body_end])
    return found


def call_arguments(code, start):
    """Top-level arguments of the call whose name ends just before start's '('."""
    open_paren = code.index("(", start)
    inner = code[open_paren + 1:matching(code, open_paren, "(", ")") - 1]
    args, depth, current = [], 0, ""
    for char in inner:
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        if char == "," and depth == 0:
            args.append(" ".join(current.split()))
            current = ""
        else:
            current += char
    args.append(" ".join(current.split()))
    return args


def writes_to(variable):
    """Every write to `variable`, or to a cost member of it: (offset, kind)."""
    member = r"(?:\s*\))*\s*(?:->\s*|\.\s*)(?:startup_cost|total_cost)\b(?:\s*\))*"
    return re.compile(
        rf"(?<![\w.>\-]){variable}\b(?:\s*\))*\s*({ASSIGNMENT})"					# 1: = or op=
        rf"|(?<![\w.>\-]){variable}\b(?:\s*{member})?(?:\s*\))*\s*(\+\+|--)"	# 2: post-increment
        rf"|(\+\+|--)\s*{variable}\b(?!\s*(?:->|\.|\[|\())"				# 3: pre-increment
        rf"|(?<![\w.>\-]){variable}\s*{member}\s*{ASSIGNMENT}"	# a member assigned
        rf"|(\+\+|--)\s*{variable}\s*{member}")							# 4: a member incremented


def whole_identifier(code, match):
    """Regex word boundaries split identifiers at combining marks and GNU '$'."""
    return whole_identifier_span(code, match.start(), match.end())


def identifier_continues(char):
    return char == '$' or ('A' + char).isidentifier()


def c11_identifier_continues(char):
    """Also recognize the C11 continuations outside Python's Unicode XID set."""
    if identifier_continues(char):
        return True
    point = ord(char)
    if point < 0x80:
        return False
    if point >= 0x10000:
        return point <= 0xEFFFD and (point & 0xFFFF) <= 0xFFFD
    index = bisect.bisect_right(C11_IDENTIFIER_BMP, (point, 0xFFFF)) - 1
    return index >= 0 and point <= C11_IDENTIFIER_BMP[index][1]


def whole_identifier_span(code, start, end, continues=identifier_continues):
    return not ((start and continues(code[start - 1]))
                or (end < len(code) and continues(code[end])))


def read_cost_type_is_whole(code, match):
    """A type-bearing match can include qualifiers, names and initializers."""
    start = code.index(READ_COST_NAME, match.start(), match.end())
    return whole_identifier_span(code, start, start + len(READ_COST_NAME), c11_identifier_continues)


def core_name_tokens(code, patterns):
    """(offset, kind, name) for each of core's names in `code`, wherever its
    parenthesis lies. The kind is the pattern's call kind when the name is
    followed by `(`, and "names" when it is not: an address taken, an alias."""
    tokens = []
    for pattern, called in patterns:
        for found in pattern.finditer(code):
            if not whole_identifier(code, found):
                continue
            is_called = code[found.end():].lstrip().startswith("(")
            tokens.append((found.start(), called if is_called else "names", found.group(1)))
    return tokens


# Core's names, each with the kind of a call to it.
COST_SETTING_NAMES = (COST_PARAMETERS, "names")
COSTER_NAMES = (CORE_COST_NAMES, "calls")
CONSTRUCTOR_NAMES = (PATH_CONSTRUCTOR_NAMES, "builds")


def named_cost_tokens(code):
    """Every core cost setting and coster named in `code`, called or not, over
    the whole text."""
    return sorted(core_name_tokens(code, (COST_SETTING_NAMES, COSTER_NAMES)))


def constructor_tokens(code):
    """Every core path constructor named in `code`, called or not."""
    return sorted(core_name_tokens(code, (CONSTRUCTOR_NAMES,)))


def opening_parenthesis(text):
    """Find the opening parenthesis for the ')' at the end of `text`."""
    depth = 0
    for index in range(len(text) - 1, -1, -1):
        if text[index] == ")":
            depth += 1
        elif text[index] == "(":
            depth -= 1
            if depth == 0:
                return index
    return None


def spells_cast(text, earlier=""):
    """Recognize built-in, tagged, and directly visible typedef spellings."""
    words = DECL_WORD.findall(text)
    if len(words) == 1 and (words[0] == "Cost" or re.search(
            rf"\btypedef\b[^;{{}}]*\b{re.escape(words[0])}\s*;", earlier)):
        return True
    return (bool(words) and words[0] in DECL_BUILTINS | DECL_MODIFIERS
            and (len(words) <= 2 or set(words).issubset(DECL_KEYWORDS)))


def follows_call_or_control(code, operator):
    """The previous ')' closes a call or control header, not a grouped lvalue."""
    before = code[:operator].rstrip()
    if not before.endswith(")"):
        return False
    # Preprocessing tokens do not participate in C expression grouping.
    before = DIRECTIVE.sub(' ', before)
    # Check every enclosing group. A call argument stays a read even when
    # its result is dereferenced and the entire lvalue is parenthesized.
    while before.endswith(')'):
        if closes_call_or_control(before):
            return True
        before = before[:-1].rstrip()
    return False


def closes_call_or_control(before):
    index = opening_parenthesis(before)
    if index is None:
        return False
    prefix = before[:index].rstrip()
    if prefix.endswith(")"):
        previous = opening_parenthesis(prefix)
        return previous is None or not (spells_cast(prefix[previous + 1:-1], prefix[:previous])
                                        or ends_in_control_keyword(prefix[:previous]))
    if prefix.endswith("]"):
        return True
    word = re.search(r"\w+$", prefix)
    return bool(word and word.group() not in {"return", "case", "else", "do", "_Generic", "__extension__"})


def ends_in_control_keyword(text):
    return re.search(r"\b(?:if|while|for|switch)\s*$", text) is not None


def is_postfix_increment(code, operator):
    """Do not treat a postfix ++ followed by binary '*' as a prefix write."""
    # Another identifier immediately after '++' cannot follow a postfix
    # expression here; this also handles casts with opaque typedef names.
    if DECL_WORD.match(code[operator + 2:].lstrip()):
        return False
    before = DIRECTIVE.sub(' ', code[:operator]).rstrip()
    if before.endswith("]"):
        return True
    if before.endswith(")"):
        index = opening_parenthesis(before)
        return index is None or not (spells_cast(before[index + 1:-1], before[:index])
                                     or ends_in_control_keyword(before[:index]))
    word = re.search(r"\w+$", before)
    return bool(word and word.group() not in {"return", "case", "else", "do", "sizeof", "_Alignof", "__extension__"})


def follows_member_selector(source, offset):
    """Check the preceding source token without crossing a directive."""
    while offset and source[offset - 1].isspace():
        offset -= 1
    if source.endswith('.', 0, offset):
        return True
    if not source.endswith('>', 0, offset):
        return False
    # C consumes pairs of '-' as '--' before the final '>'. In 'n-->' the
    # final token is '>', not '->'.
    start = offset - 1
    while start and source[start - 1] == '-':
        start -= 1
    return (offset - 1 - start) % 2 == 1


def prefix_cost_writes(code, offset=0):
    """Scan the outer lvalue and its index expressions independently."""
    if "++" not in code and "--" not in code:
        return
    chunks, start = [], 0
    while nested := PREFIX_NESTED.search(code, start):
        opener = nested.end() - 1
        chunks.append(code[start:opener])
        indexed = code[opener] == "["
        start = matching(code, opener, "[" if indexed else "(", "]" if indexed else ")")
        yield from prefix_cost_writes(code[opener + 1:start - 1], offset + opener + 1)
        padding = " " * (start - opener)
        chunks.append(padding if indexed else "(" + padding[2:] + ")")
    outer = "".join(chunks) + code[start:]
    # Grouped pointer arithmetic is a receiver, like the equivalent subscript.
    # Keep the original offsets so the prefix/postfix check sees the real tokens.
    outer = re.sub(r'\([^(){};]*?(?<![+-])[+-](?![+>\-])[^(){};]*\)(?=\s*->)',
                   lambda group: '(_' + ' ' * (len(group.group()) - 3) + ')', outer)
    for match in PREFIX_COST_WRITE.finditer(outer):
        if is_postfix_increment(code, match.start()):
            continue
        receiver = outer[match.end(1):match.start(2)]
        if receiver.count(")") > receiver.count("("):
            continue  # e.g. (++p)->field increments p, not field.
        operator, field = match.groups()
        if match.end() < len(outer) and ('A' + outer[match.end()]).isidentifier():
            continue
        yield offset + match.start(), field, operator, None


def cost_writes(code):
    """Yield (offset, field, operator, value) for direct member writes."""
    # Preserve branch contents without treating conditional directives as C tokens.
    code = CONDITIONAL_LINE.sub(lambda m: ' ' * len(m.group()), code)
    for match in COST_WRITE.finditer(code):
        field, assign, value, postfix = match.groups()
        if follows_call_or_control(code, match.start(2) if assign else match.start(4)):
            continue
        yield match.start(), field, assign or postfix, value
    yield from prefix_cost_writes(code)


def write_tokens(code):
    """Every write to a cost member in `code`."""
    return [(offset, "writes", "path cost write") for offset, _, _, _ in cost_writes(code)]


def pricing_tokens(code):
    """Every place `code` prices something: (offset, kind, token)."""
    return sorted(named_cost_tokens(code) + constructor_tokens(code) + write_tokens(code))


def argument_tokens(code):
    """Every cost member's name passed as an argument in `code`."""
    return [(m.start(), "passes", m.group(1)) for m in COST_MEMBER_ARGUMENT.finditer(code)]


def dialect_tokens(text):
    """Spellings whose tokens depend on the C dialect the build selects.

    The build takes the compiler's default from C11 on (gnu17 before GCC 15,
    gnu23 since), so a raw string or a digit separator would be read one way
    here and another by the compiler. Each is refused, like a trigraph."""
    found = []
    for token in TOKEN.finditer(text):
        if token.group("raw"):
            found.append((token.start(), "a raw string literal"))
        elif token.group("number") and "'" in token.group():
            found.append((token.start(), "a digit separator"))
    return found


ASM_LABEL = re.compile(r"\b(?:__asm__|__asm|asm)\s*\(")
RENAME_PRAGMA = re.compile(r"\bredefine_extname\b")
PRAGMA = re.compile(DIRECTIVE_START + r"pragma\b[^\n]*", re.M)
PRAGMA_OPERATOR = re.compile(r"\b_Pragma\b")
ASM_WORD = re.compile(r"\b(?:__asm__|__asm|asm)\b")
EMBED = re.compile(DIRECTIVE_START + r"embed\b", re.M)
STATEMENT_KEYWORDS = {"else", "do", "return", "case", "default", "goto"}


def rename_tokens(code, text):
    """Link-time renames: an asm label on a declarator, or redefine_extname.

    `code` is the masked text and `text` the spliced source at the same
    offsets, so a _Pragma's string operand can be read. A rename sends a use
    of a name elsewhere, as a macro named like it would."""
    for found in ASM_LABEL.finditer(code):
        before = code[:found.start()].rstrip()
        if not before:
            continue
        if before[-1] == ")":
            opener, depth = len(before) - 1, 0
            while opener >= 0:
                depth += {")": 1, "(": -1}.get(before[opener], 0)
                if depth == 0:
                    break
                opener -= 1
            head = re.search(r"(\w+)\s*$", before[:max(opener, 0)])
            if head and head.group(1) in {"if", "while", "for", "switch"}:
                continue  # asm statement as the body of a control statement
        elif before[-1] == "]" or before[-1] == "$" or ("A" + before[-1]).isidentifier():
            word = re.search(r"[\w$]+$", before)
            if word and word.group() in STATEMENT_KEYWORDS:
                continue
        else:
            continue  # an asm statement or a file-scope asm block
        yield found.start(), "an asm label"
    for found in PRAGMA.finditer(code):
        if RENAME_PRAGMA.search(found.group()):
            yield found.start(), "a redefine_extname pragma"


def refused_tokens(code, text):
    """Spellings the guard refuses rather than reads, with their findings."""
    rename = "renames a symbol at link time; a use of the model's names would not reach the model"
    for offset, kind in rename_tokens(code, text):
        yield offset, f"{kind} {rename}"
    for found in PRAGMA_OPERATOR.finditer(code):
        if whole_identifier(code, found):
            yield found.start(), ("a _Pragma operator, which can rename a symbol or sit inside "
                                  "a statement; write a #pragma line")
    for macro in MACRO.finditer(code):
        if any(whole_identifier(code, word) for word in ASM_WORD.finditer(code, macro.start(), macro.end())):
            yield macro.start("mark"), ("a macro naming asm, which could label a declaration "
                                        "out of sight; write asm where it is used")
    for found in EMBED.finditer(code):
        yield found.start("mark"), ("an #embed directive; the guard does not read the bytes or "
                                    "tokens it puts into a statement")


def check_renames(name, code, text, problems):
    for offset, finding in sorted(refused_tokens(code, text)):
        problems.append(f"{name}:{line_of(code, offset)}: {finding}")


def check_name_shapes(name, code, problems):
    """An identifier is read as written, not as a universal character name."""
    for found in ENCODED_NAME.finditer(code):
        problems.append(f"{name}:{line_of(code, found.start())}: a name written with a "
                        f"universal character name; names are read as written")


def pointer_parameter(parameter, relation):
    """Whether one parameter of a function's list is `relation`, declared a
    pointer: one or more type words, one star (wherever the spaces are),
    qualifier words, then the name."""
    return re.fullmatch(rf"\s*[A-Za-z_]\w*(?:\s+[A-Za-z_]\w*)*\s*\*\s*(?:[A-Za-z_]\w*\s+)*{relation}\s*",
                        parameter) is not None


def split_top_level(text, separator):
    """`text` split at each `separator` outside brackets."""
    parts, depth, current = [], 0, ""
    for char in text:
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        if char == separator and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += char
    return parts + [current]


def check_macros(name, code, problems, model_names, setters=True):
    """The macro rules, over the whole text of a file. With `setters` (a face
    or a lakehouse header) a macro that takes parameters may not assign or
    increment at all; in any other lakehouse source only what a macro names
    is judged."""
    for macro in MACRO.finditer(code):
        text = macro.group(0)
        line = line_of(code, macro.start("mark"))
        identifier = identifier_pattern(text)
        declaration = re.search(rf"\bdefine\s+({identifier})(\([^)]*\))?(.*)", text, re.S)
        if declaration is None:
            continue  # A leading universal character name is diagnosed separately.
        macro_name, parameters, body = declaration.groups()
        where = f"{name}:{line}"
        if any(whole_identifier_span(body, token.start(), token.end(), c11_identifier_continues)
               for token in READ_COST_TOKEN.finditer(body)):
            problems.append(f"{where}: a macro names the LakehouseReadCost type; spell the model type directly")
        if macro_name in model_names:
            problems.append(f"{where}: a macro is named like the model's {macro_name}; a use "
                            f"of that name would not reach the model")
        writes_cost = next(cost_writes(text), None) is not None
        if writes_cost:
            problems.append(f"{where}: a macro assigns a path cost; read costs come from "
                            f"{MODEL} in read_planning.c")
        elif (any(whole_identifier(body, token) for token in COST_MEMBER.finditer(body))
              and not ALIAS.fullmatch(body)):
            problems.append(f"{where}: a macro names a cost member; read costs come from "
                            f"{MODEL} in read_planning.c")
        constructor = next((token for token in PATH_CONSTRUCTOR_NAMES.finditer(body)
                            if whole_identifier(body, token)), None)
        if constructor:
            called = body[constructor.end():].lstrip().startswith("(")
            problems.append(f"{where}: a macro "
                            f"{'builds a path core prices' if called else 'names a core path constructor'} "
                            f"({constructor.group(1)})")
        for pattern, what in ((CORE_COST_NAMES, "a core coster"),
                              (COST_PARAMETERS, "a core cost setting")):
            found = next((token for token in pattern.finditer(body) if whole_identifier(body, token)), None)
            if found:
                problems.append(f"{where}: a macro names {what} ({found.group(1)}); "
                                f"read costs come from {MODEL} in read_planning.c")
        if "##" in text or "%:%:" in text:
            problems.append(f"{where}: a macro pastes tokens; a cost name cannot be "
                            f"assembled here")
        if ALIAS.fullmatch(body):
            problems.append(f"{where}: a macro aliases a cost name")
        if setters and parameters and re.search(rf"{COMPOUND_OPERATOR}=|\+\+|--", body):
            problems.append(f"{where}: a macro that takes parameters contains a compound "
                            f"assignment or an increment")
        elif setters and parameters and PLAIN_ASSIGNMENT.search(body) and not writes_cost:
            problems.append(f"{where}: a macro that takes parameters contains an assignment")


def keep_cuts(text, source):
    """`text`, which is as long as `source`: it remembers `source`'s cuts."""
    kept = Spliced(text)
    kept.cuts = source.cuts
    kept.removed = source.removed
    kept.newlines = source.newlines
    return kept


def without_macros(code):
    """`code` with every macro blanked, keeping line numbers: the macro rules
    judge macros, the statement rules judge statements."""
    masked = MACRO.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), code)
    # Non-conditional control directives emit no C expression tokens.
    masked = re.sub(DIRECTIVE_START + r'(?:(?:line|undef|pragma)\b[^\n]*|\d+\b[^\n]*)?$',
                    lambda m: ' ' * len(m.group()), masked, flags=re.M)
    return keep_cuts(ungroup_model_calls(masked), code)


def ungroup_model_calls(code, names=f'{MODEL}|{PARTIAL_COST}|{PARTIAL_SHAPE}'):
    """Give argument, initialization and write checks the same direct call spelling."""
    unwrapped = None
    for token in re.finditer(rf'\b(?:{names})\b', code):
        # Require parentheses on both sides of the entire token; an adjacent
        # identifier continuation cannot be mistaken for grouping whitespace.
        left, right = token.span()
        pairs = []
        while True:
            while left and code[left - 1].isspace():
                left -= 1
            while right < len(code) and code[right].isspace():
                right += 1
            if not left or code[left - 1] != '(' or not code.startswith(')', right):
                break
            pairs.append((left - 1, right))
            left, right = left - 1, right + 1
        if pairs and code.startswith('(', right) and not closes_call_or_control(code[:pairs[-1][1] + 1]):
            if unwrapped is None:
                unwrapped = list(code)
            for start, end in pairs:
                unwrapped[start] = unwrapped[end] = ' '
    return ''.join(unwrapped) if unwrapped is not None else code


def declared_model_values(code, found, offset):
    """Model parameters and preceding declarations in still-open blocks."""
    for _, end, params, body_start, body in found.values():
        if body_start <= offset < end:
            body = without_decl_attributes(body, preserve_offsets=True)
            scopes = [set(local_declarators(READ_COST_DECL, without_decl_attributes(params), '',
                                            type_is_whole=read_cost_type_is_whole))]
            cursor = 0
            while token := MODEL_SCOPE.search(body, cursor, offset - body_start):
                cursor = token.end()
                if token.group(1) and not read_cost_type_is_whole(body, token):
                    continue
                if token.group() not in ('{', '}'):
                    expires = loop_binding_end(body, token.start())
                    if expires is not None and expires <= offset - body_start:
                        if token.lastgroup == 'record':
                            # Skip the record body too: its brace is no block.
                            cursor = matching(body, cursor - 1, '{', '}')
                        continue
                if token.lastgroup == 'record':
                    # Record braces are not a block. Its object declarator may
                    # hide a model value until the enclosing block closes.
                    cursor = matching(body, cursor - 1, '{', '}')
                    if inside_parameter_list(body, token.start()):
                        continue
                    if obj := DECL_WORD.match(body[cursor:offset - body_start].lstrip()):
                        scopes[-1].discard(obj.group())
                elif token.group() not in ('{', '}') and inside_parameter_list(body, token.start()):
                    continue
                elif token.lastgroup == 'object':
                    scopes[-1].discard(token.group('object'))
                elif token.group() == '{':
                    scopes.append(scopes[-1].copy())
                elif token.group() == '}':
                    if len(scopes) > 1:
                        scopes.pop()
                else:
                    scopes[-1].add(token.group(1))
            return scopes[-1]
    return set()


def model_cost_at(code, offset, source, source_base=0):
    """Recognize a call prefix, unless its cost result is projected to a field."""
    call = MODEL_CALL.match(code, offset)
    if not call:
        return False
    if source is None:
        return True
    close = matching(code, call.end() - 1, '(', ')')
    member = RESULT_MEMBER.match(code, close)
    if not member:
        return True
    # Across directives the projected call or selector might come from a
    # different branch. Keep the old result and let the AST decide.
    return DIRECTIVE.search(source, source_base + offset, source_base + member.end()) is not None


def check_model_values(name, code, found, problems, *, source, header=False):
    """A LakehouseReadCost is made only by the model, one per declaration, inside
    a function, and never changed."""
    # An explicit typeof(type) is the same type, not an inferred expression.
    # Blank only the wrapper so function offsets and physical lines survive.
    wrapped = re.compile(rf"\b(?:_Atomic|(?:__)?typeof(?:__|_unqual)?)\s*\(\s*"
                         rf"({TYPE_QUALIFIER}{READ_COST_TYPE}\s*{TYPE_QUALIFIER})\)")
    if wrapped.search(code):
        def unwrap(match):
            if not read_cost_type_is_whole(code, match):
                return match.group()
            prefix = code[match.start():match.start(1)]
            return re.sub(r"[^\n]", " ", prefix) + match.group(1) + " "
        code = keep_cuts(wrapped.sub(unwrap, code), code)
        found = functions(code)
    initializers = without_decl_attributes(code, preserve_offsets=True)
    aggregates = [(body.end(), matching(initializers, body.end() - 1, "{", "}"))
                  for body in AGGREGATE_BODY.finditer(initializers)]
    # A pointer first in a declaration does not make later declarators pointers.
    for pointer in re.finditer(rf"{READ_COST_TYPE}\s*{TYPE_QUALIFIER}(?:\(\s*)*\*", initializers):
        if not read_cost_type_is_whole(initializers, pointer):
            continue
        boundary = max(initializers.rfind(char, 0, pointer.start()) for char in ';{}')
        prefix = initializers[boundary + 1:pointer.start()]
        if prefix.count('(') > prefix.count(')'):
            continue  # Commas here separate parameters, not object declarators.
        end = initializers.find(';', pointer.end())
        parts = split_top_level(initializers[pointer.start():end], ',')
        if any(re.match(rf"\s*{TYPE_QUALIFIER}(?:\(\s*)*(?!{QUALIFIER_WORD})\w+(?:\s*\))*\s*(?:=|\[|$)", part)
               for part in parts[1:]):
            problems.append(f"{name}:{line_of(code, pointer.start())}: declares more than one "
                            "LakehouseReadCost in one declaration; declare each on its own")
    for match in READ_COST_DECL.finditer(initializers):
        if not read_cost_type_is_whole(initializers, match):
            continue
        statement = code[max(code.rfind(char, 0, match.start()) for char in ";{}") + 1:match.start()]
        if any(start <= match.start() < end for start, end in aggregates):
            problems.append(f"{name}:{line_of(code, match.start())}: may not embed a LakehouseReadCost in an aggregate")
            continue
        if re.search(r"\btypedef\b", statement):
            problems.append(f"{name}:{line_of(code, match.start())}: may not alias the LakehouseReadCost type")
            continue
        declarator_tail = initializers[match.end():].lstrip()
        if declarator_tail.startswith("["):
            problems.append(f"{name}:{line_of(code, match.start())}: may not declare an array of model values")
        if statement.count("(") > statement.count(")"):
            continue						# a parameter, of a definition or a prototype
        if declarator_tail.startswith("("):
            continue						# a function's return type
        if not any(body_start <= match.start() < end
                   for _, end, _, body_start, _ in found.values()):
            problems.append(f"{name}:{line_of(code, match.start())}: declares a "
                            f"LakehouseReadCost outside a function; a model value lives in "
                            f"the function that takes it from the model")
            continue
        if re.search(r"\b(?:static|_Thread_local|thread_local|__thread)\b", statement + match.group()):
            problems.append(f"{name}:{line_of(code, match.start())}: a model value cannot have static storage")
        if header:
            problems.append(f"{name}:{line_of(code, match.start())}: a header cannot hold a model value")
        end = code.find(";", match.end())
        if len(split_top_level(code[match.start():end if end >= 0 else len(code)], ",")) > 1:
            problems.append(f"{name}:{line_of(code, match.start())}: declares more than one "
                            f"LakehouseReadCost in one declaration; declare each on its own")
    for text, pattern in ((initializers, COST_INITIALIZER), (code, COMPOUND_LITERAL)):
        for match in pattern.finditer(text):
            if not read_cost_type_is_whole(text, match):
                continue
            if pattern is COST_INITIALIZER and model_cost_at(text, match.end(), source):
                continue
            problems.append(f"{name}:{line_of(code, match.start())}: builds a "
                            f"LakehouseReadCost by hand; only {MODEL} (read_planning.c) "
                            f"makes one")
    for function, (_, _, params, body_start, body) in found.items():
        params = without_decl_attributes(params, preserve_offsets=True)
        body = without_decl_attributes(body, preserve_offsets=True)
        combined = params + body
        for variable in local_declarators(READ_COST_DECL, params, body, type_is_whole=read_cost_type_is_whole):
            for write in writes_to(variable).finditer(combined):
                op = 1 if write.group(1) else 2
                if write.group(op) and follows_call_or_control(combined, write.start(op)):
                    continue
                # Parameter text and body are not contiguous in the source.
                body_source = source if write.end() >= len(params) else None
                made = write.group(1) == "=" and model_cost_at(
                    combined, write.end(), body_source, body_start - len(params))
                if not made:
                    problems.append(
                        f"{function}: writes {variable} ('{' '.join(write.group(0).split())}'), and "
                        f"a LakehouseReadCost is assigned only by = {MODEL}(...)")


def check_face(name, code, problems, model_names):
    check_name_shapes(name, code, problems)
    check_macros(name, code, problems, model_names)
    # For receiver lookbehind, a directive is a boundary, not whitespace
    # or source tokens. Keep offsets aligned with the statement projection.
    unprojected = code
    selector_source = DIRECTIVE.sub(lambda m: '#' * len(m.group()), code)
    code = without_macros(code)			# statements are judged without the macros
    for offset, kind, token in named_cost_tokens(code):
        problems.append(f"{name}:{line_of(code, offset)}: {kind} {token}; read costs "
                        f"come from {MODEL} in read_planning.c")

    # Use one statement projection for grouped callees, constructors and
    # pricing arguments. Keep token checks above on the original spelling.
    statements = CONDITIONAL_LINE.sub(lambda m: ' ' * len(m.group()), code)
    code = keep_cuts(ungroup_model_calls(statements), code)
    found = functions(code)
    for offset, kind, constructor in constructor_tokens(code):
        line = line_of(code, offset)
        if kind == "names":
            problems.append(f"{name}:{line}: names a core path constructor ({constructor}) "
                            f"without calling it; a read's cost comes from {MODEL}")
            continue
        args = call_arguments(code, offset)
        if constructor == "create_foreignscan_path":
            # create_foreignscan_path(root, rel, target, rows, disabled_nodes,
            #                         startup_cost, total_cost, ...)
            values = declared_model_values(code, found, offset)
            costs = args[5:7]
            sources = [PRICE_SOURCE.fullmatch(cost) for cost in costs]
            ok = (len(sources) == 2 and all(sources)
                  and [source.group(2) for source in sources] == list(COST_FIELDS)
                  and all(source.group(1) in values for source in sources))
            if not ok:
                problems.append(f"{name}:{line}: passes create_foreignscan_path costs "
                                f"{costs}, not the model's cost")
        elif (name, constructor) in FLAT_PATH_COSTS:
            if tuple(args[5:7]) != FLAT_PATH_COSTS[(name, constructor)]:
                problems.append(f"{name}:{line}: the count path's flat cost is "
                                f"{args[5:7]}, not the registered "
                                f"{list(FLAT_PATH_COSTS[(name, constructor)])}")
        else:
            problems.append(f"{name}:{line}: builds a path core prices ({constructor}); a "
                            f"read's cost comes from {MODEL}")

    for offset, field, operator, rhs in cost_writes(code):
        line = line_of(code, offset)
        if operator != "=":
            problems.append(f"{name}:{line}: changes {field} with '{operator}'; a path "
                            f"cost is set once, from the model's cost")
            continue
        value = " ".join(rhs.split()).rstrip(";").strip()
        source = PRICE_SOURCE.fullmatch(value)
        if not source or source.group(2) != field:
            problems.append(f"{name}:{line}: sets {field} from '{value}', not from the "
                            f"model's cost")
        elif source.group(1) not in declared_model_values(code, found, offset):
            problems.append(f"{name}:{line}: sets {field} from '{value}', but "
                            f"{source.group(1)} is no LakehouseReadCost this function "
                            f"takes from the model")

    for offset, kind, member in argument_tokens(code):
        problems.append(f"{name}:{line_of(code, offset)}: passes the cost member's name "
                        f"{member} as an argument; a path cost is set from the model's cost")

    check_model_values(name, code, found, problems, source=unprojected)

    for match in re.finditer(rf"\b{MODEL}\s*\(", code):
        if match.start() and ('A' + code[match.start() - 1]).isidentifier():
            continue
        if follows_member_selector(selector_source, match.start()):
            continue  # A selected callback is not the shared model function.
        args = call_arguments(code, match.start())
        line = line_of(code, match.start())
        rows = re.fullmatch(r"(\w+)->rows", args[0]) if args else None
        pages = re.fullmatch(r"(\w+)->pages", args[1]) if len(args) > 1 else None
        if not (len(args) == 2 and rows and pages and rows.group(1) == pages.group(1)):
            problems.append(f"{name}:{line}: calls {MODEL} with "
                            f"{args}, not a relation's own x->rows and x->pages")
            continue
        relation = rows.group(1)
        enclosing = [params for start, end, params, _, _ in found.values()
                     if start <= match.start() < end]
        if not any(pointer_parameter(parameter, relation)
                   for params in enclosing for parameter in split_top_level(params, ",")):
            problems.append(f"{name}:{line}: calls {MODEL} on {relation}, which is not a "
                            f"pointer parameter of its function; the model reads the "
                            f"relation the planner passed in")
        reference = rf"{relation}(?:\s*\))*\s*->\s*"
        inputs = re.compile(rf"(?=(?<![\w.>]){reference}(rows|pages|tuples)\b(?:\s*\))*\s*"
                            rf"({ASSIGNMENT}|\+\+|--)|(?:\+\+|--)[\s(]*{reference}"
                            rf"(rows|pages|tuples)\b)")
        for write in inputs.finditer(code):
            # A namesake member is not the relation parameter. A selector
            # separated from it by a directive may be conditionally absent.
            if follows_member_selector(selector_source, write.start()):
                continue
            # A postfix increment cannot be followed directly by another
            # identifier or a grouped lvalue. The prefix arm admits only these.
            receiver = code[write.start():write.end(3)] if write.group(3) else ""
            if receiver.count(")") > receiver.count("("):
                continue  # (++rel)->pages changes the receiver, not the field.
            if write.group(2) and follows_call_or_control(code, write.start(2)):
                continue
            problems.append(f"{name}:{line_of(code, write.start())}: writes "
                            f"{relation}->{write.group(1) or write.group(3)}, an input of "
                            f"{MODEL}; the model reads the relation's own estimate")

    for match in re.finditer(rf"\b{PARTIAL_COST}\s*\(", code):
        if match.start() and ('A' + code[match.start() - 1]).isidentifier():
            continue
        args = call_arguments(code, match.start())
        values = declared_model_values(code, found, match.start())
        if len(args) != 4 or args[2] not in values:
            problems.append(f"{name}:{line_of(code, match.start())}: passes {PARTIAL_COST} "
                            f"the cost {args[2:3]}, not a LakehouseReadCost its function "
                            f"takes from the model")
    for function, (_, _, params, _, body) in found.items():
        for pointer, shape in local_declarators(SHAPE_DECL, params, body):
            for write in shape_writes(params + body, shape, pointer):
                problems.append(f"{function}: writes the partial shape {shape} "
                                f"('{' '.join(write.split())}'); only "
                                f"{PARTIAL_SHAPE} fills it")

    for function, calls in ENTRY_POINTS[name].items():
        if function not in found:
            problems.append(f"{name}: entry point {function} not found")
            continue
        for call in calls:
            if not has_call(found[function][4], call):
                problems.append(f"{name}: {function} does not call {call} (read_planning.c)")


def shape_writes(code, shape, pointer):
    """Scan each reference, including references inside balanced subscripts."""
    receiver = re.compile(rf'(?=(?P<prefix>(?:\+\+|--)[\s(]*{shape}\b)|(?<![\w.>]){shape}\b(?P<tail>(?:\s*\))*\s*))')
    suffix = re.compile(rf'\s*(?:(?:\.|->)\s*\w+)?(?:\s*\))*\s*(?P<op>{ASSIGNMENT}|\+\+|--)')
    for match in receiver.finditer(code):
        prefix = match.group('prefix')
        if prefix:
            # (++(ptr))->field moves the pointer; ++(ptr)->field writes a member.
            closes = prefix.count('(')
            if not pointer or re.match(rf'(?:\s*\)){{0,{closes}}}\s*(?:->|\[)', code[match.end('prefix'):]):
                yield prefix
            continue
        at = match.end('tail')
        while code.startswith('[', at):
            at = matching(code, at, '[', ']')
            while at < len(code) and code[at].isspace():
                at += 1
        operation = suffix.match(code, at)
        if not operation or follows_call_or_control(code, operation.start('op')):
            continue
        write = code[match.start():operation.end()]
        if pointer and operation.group('op') in ('++', '--') and not re.search(r'->|\[', write):
            continue
        yield write


def statement_start(body, offset):
    """Find the current statement without splitting inside a compound literal."""
    depth = 0
    for at in range(offset - 1, -1, -1):
        char = body[at]
        if char == ';' and not depth:
            return at + 1
        if char == '}':
            depth += 1
        elif char == '{':
            if not depth:
                return at + 1
            depth -= 1
    return 0


def statement_end(body, at):
    """End of the C statement starting at `at`, including unbraced bodies."""
    while at < len(body) and body[at].isspace():
        at += 1
    if body.startswith('{', at):
        return matching(body, at, '{', '}')
    keyword = re.match(r'(if|for|while|switch|do|else)\b', body[at:])
    if keyword and keyword.group(1) != 'do' and keyword.group(1) != 'else':
        paren = body.find('(', at)
        end = statement_end(body, matching(body, paren, '(', ')'))
        if keyword.group(1) == 'if':
            following = re.match(r'\s*else\b', body[end:])
            if following:
                end = statement_end(body, end + following.end())
        return end
    if keyword:
        end = statement_end(body, at + keyword.end())
        if keyword.group(1) == 'do':
            tail = re.match(r'\s*while\s*\(', body[end:])
            if tail:
                end = matching(body, end + tail.end() - 1, '(', ')')
                semicolon = body.find(';', end)
                end = len(body) if semicolon < 0 else semicolon + 1
        return end
    depth = 0
    for index in range(at, len(body)):
        char = body[index]
        if char in '([{':
            depth += 1
        elif char in ')]}':
            if depth == 0:
                return index
            depth -= 1
        elif char == ';' and depth == 0:
            return index + 1
    return len(body)


def loop_binding_end(body, offset):
    """A for initializer binds through the controlled statement, not the block."""
    start = statement_start(body, offset)
    loop = re.search(r'\bfor\s*\(', body[start:offset])
    if not loop:
        return None
    return statement_end(body, matching(body, start + loop.end() - 1, '(', ')'))


def inside_parameter_list(body, offset):
    """An object declarator inside a prototype cannot bind in the enclosing block."""
    prefix = body[statement_start(body, offset):offset]
    # The outer for parenthesis encloses a statement, not a prototype.
    # Nested callback declarations in its initializer still add depth.
    prefix = re.sub(r'\bfor\s*\(', '', prefix, count=1)
    return prefix.count('(') > prefix.count(')')


def local_declarators(pattern, params, body, *, type_is_whole=None):
    """Function parameters and local declarations, excluding prototype arguments."""
    names = set()
    for text in (params, body):
        for declaration in pattern.finditer(text):
            if type_is_whole is not None and not type_is_whole(text, declaration):
                continue
            if not inside_parameter_list(text, declaration.start()):
                names.add(declaration.group(1) if pattern.groups == 1 else declaration.groups())
    return sorted(names)


def typedef_in_scope(body, word, offset):
    """Whether `word` names a typedef visible at `offset` in this body.

    Follows blocks: a typedef in a closed block has expired, and an object
    or function pointer declared under the same name in an open block hides
    it. A typedef at file scope is not consulted (a tracked limit)."""
    name = re.escape(word)
    events = re.compile(
        rf"(?P<open>\{{)|(?P<close>\}})"
        rf"|(?P<type>\btypedef\b[^;{{}}]*\b{name}\b[^;{{}}]*;)"
        rf"|(?P<object>\(\s*\*\s*{name}\s*\)"
        rf"|\b(?!(?:typedef|return|sizeof|case|goto)\b)[^\W\d]\w*\s*\**\s*\b{name}\s*(?=[=;,\[]))")
    scopes = [False]
    for event in events.finditer(body, 0, offset):
        if event.lastgroup == "open":
            scopes.append(scopes[-1])
        elif event.lastgroup == "close":
            if len(scopes) > 1:
                scopes.pop()
        else:
            scopes[-1] = event.lastgroup == "type"
    return scopes[-1]


def has_call(body, name):
    """Recognize a call, not a block-local prototype under the same name."""
    body = re.sub(r"\b__extension__\b", " ", without_decl_attributes(body))
    body = ungroup_model_calls(body, name)
    pointer = re.compile(rf'(?:\b\w+|,)\s*(?:\(\s*)+\*\s*{TYPE_QUALIFIER}{name}\s*(?:\)\s*)+\(')
    hidden_until = 0
    declarations = iter(pointer.finditer(body))
    declaration = next(declarations, None)
    for occurrence in re.finditer(rf"\b{name}\b", body):
        offset = occurrence.start()
        while declaration and declaration.start() <= offset:
            # Only the first unmatched close after a declaration ends its
            # scope. Earlier completed blocks have no bearing on visibility.
            start = declaration.start()
            if start >= hidden_until and not inside_parameter_list(body, start):
                hidden_until = (loop_binding_end(body, start) or
                                start + matching('{' + body[start:], 0, '{', '}') - 1)
            declaration = next(declarations, None)
        if offset < hidden_until:
            continue
        if not whole_identifier(body, occurrence):
            continue
        before, after = body[:offset].rstrip(), body[occurrence.end():].lstrip()
        if before.endswith(('.', '->')) or not after.startswith('('):
            continue
        boundary = statement_start(body, offset)
        prefix = body[boundary:offset]
        parts = split_top_level(prefix, ",")
        declared = re.fullmatch(r"\s*(?:[^\W\d]\w*\s+)+(?:[*(]\s*)*", prefix)
        if len(parts) > 1 and re.fullmatch(r"[\s*(]*", parts[-1]):
            # A later declarator shares the first one's type specifiers.
            declared = re.match(r"\s*(?:[^\W\d]\w*\s+)+[*(\s]*[^\W\d]\w*", parts[0])
        # A lone identifier before '(' may be a wrapper call with whitespace,
        # not a type. Grouped declarators of a prototype require a type context.
        if re.fullmatch(r'\s*[^\W\d]\w*\s+\(\s*', prefix) and prefix.split('(')[0].strip() not in DECL_KEYWORDS:
            declared = typedef_in_scope(body, prefix.split('(')[0].strip(), boundary)
        if not declared or re.match(r"\s*(?:if|while|for|switch|return|case|else|do|sizeof|_Alignof)\b", prefix):
            return True
    return False


def check_other(name, code, problems, registered, model_names):
    """Another lakehouse source: names, macros and the registry."""
    check_name_shapes(name, code, problems)
    check_macros(name, code, problems, model_names, setters=False)
    found = functions(code)
    statements = without_macros(code)
    check_model_values(name, statements, functions(statements), problems, source=code)
    rest = code
    for function, (start, end, _, body_start, body) in found.items():
        tokens = sorted(pricing_tokens(body) + argument_tokens(body))
        rest = blank(rest, start, end)
        if not tokens:
            continue
        site = (name, function)
        if site not in PRICES_OTHER_WORK:
            for offset, kind, token in tokens:
                problems.append(f"{name}:{line_of(code, body_start + offset)}: {function} prices "
                                f"work outside the read model ({kind} {token}); a read's cost "
                                f"comes from {MODEL}, and other work is registered in "
                                f"PRICES_OTHER_WORK (scripts/check_read_planning.py)")
            continue
        registered.add(site)
        allowed = set(PRICES_OTHER_WORK[site][1])
        used = {"path cost write" if kind == "writes" else token
                for _, kind, token in tokens}
        for token in sorted(used - allowed):
            offset = next(o for o, k, t in tokens
                          if ("path cost write" if k == "writes" else t) == token)
            problems.append(f"{name}:{line_of(code, body_start + offset)}: {function} may not "
                            f"use {token} (PRICES_OTHER_WORK allows "
                            f"{sorted(allowed)})")
        for token in sorted(allowed - used):
            problems.append(f"{name}: {function} no longer uses {token}; remove it from "
                            f"PRICES_OTHER_WORK")
    rest = without_macros(keep_cuts(rest, code))
    for offset, kind, token in sorted(pricing_tokens(rest) + argument_tokens(rest)):
        problems.append(f"{name}:{line_of(code, offset)}: {kind} {token} at file scope; "
                        f"a read's cost comes from {MODEL}")


def check_header(name, code, problems, model_names):
    """A lakehouse header: names, macros and model values; a cost member is
    not written and a core path constructor is not named in one."""
    check_name_shapes(name, code, problems)
    check_macros(name, code, problems, model_names)
    statements = without_macros(code)		# statements are judged without the macros
    for offset, kind, token in named_cost_tokens(statements):
        problems.append(f"{name}:{line_of(code, offset)}: {kind} {token}; a "
                        f"header must not carry a scan cost (use read_planning.c)")
    for offset, kind, token in sorted(constructor_tokens(statements) + write_tokens(statements)
                                      + argument_tokens(statements)):
        problems.append(f"{name}:{line_of(code, offset)}: {kind} {token}; a "
                        f"header must not carry a scan cost (use read_planning.c)")
    check_model_values(name, statements, functions(statements), problems, source=code, header=True)


def tag_pattern(text):
    return rf"\b(?:struct|union|enum)\s+({identifier_pattern(text)})"


# Function-like annotations from src/include/c.h, not arbitrary functions
# that happen to start with pg_attribute_.
PG_DECL_ATTRIBUTES = (r"pg_attribute_(?:unused|no_sanitize_(?:address|alignment|function)|nonnull|"
                      r"strict_flex_array|target|counted_by|format_arg|printf|aligned|packed)")
DECL_ATTRIBUTE = re.compile(r"\b(?:__attribute__|__declspec|_Alignas|alignas|asm|__asm|__asm__|" + PG_DECL_ATTRIBUTES + r"|"
                            r"_Atomic|(?:__)?typeof(?:__|_unqual)?)\s*\(|\[\[")
DECL_WORD = re.compile(r"[^\W\d]\w*")


def identifier_pattern(text):
    """Extend regex word continuations to identifier marks present in the text."""
    if text.isascii() and '$' not in text:
        return DECL_WORD.pattern
    marks = "".join(sorted({char for char in text if not char.isalnum() and char != "_"
                            and ("A" + char).isidentifier()}))
    return rf"(?:[^\W\d]|\$)[\w${re.escape(marks)}]*"


DECL_BUILTINS = {"struct", "union", "enum", "void", "char", "int", "float", "double",
                 "signed", "unsigned", "short", "long", "_Bool", "_Complex"}
DECL_MODIFIERS = {"const", "volatile", "restrict", "__restrict", "__restrict__", "_Atomic",
                  "typedef", "extern", "static", "inline", "__inline__", "__inline", "auto", "register", "_Thread_local",
                  "pg_attribute_returns_nonnull", "pg_attribute_hot", "pg_attribute_cold", "pg_always_inline", "pg_nodiscard", "pg_noinline", "pg_noreturn", "PGDLLIMPORT", "PGDLLEXPORT", "_Noreturn", "__extension__"}
DECL_KEYWORDS = DECL_BUILTINS | DECL_MODIFIERS


def without_decl_attributes(text, *, preserve_offsets=False, keep_operands=False):
    """Remove balanced attribute groups without hiding the declarator."""
    chunks, start = [], 0
    while found := DECL_ATTRIBUTE.search(text, start):
        if found.start() and text[found.start() - 1] == '$' and not found.group().startswith('[['):
            chunks.append(text[start:found.end()])
            start = found.end()
            continue
        specifier = found.group().split("(")[0].strip()
        opener = found.group()[-1]
        end = matching(text, found.start() if opener == "[" else found.end() - 1,
                       opener, "]" if opener == "[" else ")")
        if specifier.startswith(("_Atomic", "typeof", "__typeof")):
            operand = text[found.end():end - 1].strip()
            if re.match(r"(?:struct|union|enum)\b", operand) and '{' in operand:
                substitute = operand + " "
            elif keep_operands:
                # Defer expression scanning until block and prototype scopes are gone.
                substitute = text[found.start():end]
            else:
                substitute = "int "
        elif keep_operands and specifier in {'alignas', '_Alignas'}:
            substitute = text[found.start():end]
        else:
            substitute = " "
        if preserve_offsets and substitute != text[found.start():end]:
            substitute = re.sub(r"[^\n]", " ", text[found.start():end])
        chunks.append(text[start:found.start()] + substitute)
        start = end
    return "".join(chunks) + text[start:]


def strip_braces(code, references=None):
    """Separate declarations and collect enumerators, not struct members.

    A function body ends its declaration; a braced initializer or a type
    definition leaves the surrounding declaration in progress.
    """
    names, declarations, current = set(), [], []
    start = 0
    has_parens = False
    while start < len(code):
        char = code[start]
        if char in "([":
            end = matching(code, start, char, ")" if char == "(" else "]")
            current.append(code[start:end])
            has_parens |= char == "("
            start = end
            continue
        if char == "{":
            end = matching(code, start, "{", "}")
            prefix = "".join(current)
            tag = re.search(rf"\b(struct|union|enum)(?:\s+({identifier_pattern(prefix)}))?\s*$", prefix)
            if tag:
                if tag.group(2):
                    names.add(tag.group(2))
                else:
                    # No tag precedes this body. A following identifier is
                    # an object/member declarator, not a tag name.
                    current = [prefix[:tag.start()] + "int "]
                body = code[start + 1:end - 1]
                if tag.group(1) == "enum":
                    for element in split_top_level(body, ","):
                        name = re.match(identifier_pattern(element), element.lstrip())
                        if name:
                            names.add(name.group())
                        if references is not None and "=" in element:
                            references.update(expression_tags(element.partition("=")[2], names))
                else:
                    # Member declarators are not file-scope names, but a tag
                    # or enum constant defined in a member's type can be.
                    _, nested_names = strip_braces(body, references)
                    names.update(nested_names)
            if re.match(r"\s*CATALOG\s*\(", prefix):
                # genbki.h supplies the struct specifier; its trailing
                # typedef declarator is written after the catalog body.
                current.clear()
                has_parens = False
            elif not tag and has_parens and len(split_top_level(prefix, "=")) == 1:
                declarations.append(prefix)
                current.clear()
                has_parens = False
            else:
                if not tag and references is not None:
                    references.update(expression_tags(code[start + 1:end - 1], names))
                current.append(" ")
            start = end
            continue
        if char == ";":
            declarations.append("".join(current))
            current.clear()
            has_parens = False
        else:
            current.append(char)
        start += 1
    if references is not None:
        references.update(file_scope_tags(declarations, names))
    return declarations, names


def _declarator_name(text, typed=True):
    """Read the direct declarator, not its parameter list or array bound."""
    suffix = re.search(r"[\[(]", text)
    prefix = text[:suffix.start()] if suffix else text
    words = re.findall(identifier_pattern(prefix), prefix)
    identifiers = [word for word in words if word not in DECL_KEYWORDS]
    if suffix and suffix.group() == "(":
        end = matching(text, suffix.start(), "(", ")")
        inner = text[suffix.start() + 1:end - 1].strip()
        # A parenthesized identifier after only a type is a declarator,
        # while the first parenthesis after a name starts a suffix.
        tagged = any(word in {"struct", "union", "enum"} for word in words)
        built_in = any(word in DECL_BUILTINS for word in words)
        only_type = typed and len(identifiers) <= int(tagged or not built_in)
        grouped_name = re.match(identifier_pattern(inner) + r"(?:\s*[\[(]|\s*$)", inner)
        if inner.startswith(("*", "(")) or ((only_type or not identifiers) and grouped_name):
            return _declarator_name(inner, typed=False)
    return identifiers[-1] if identifiers else None


def _declared_names(declaration):
    """Names of declarators and standalone forward tags, not initializers."""
    names = set()
    declaration = declaration.strip()
    if re.match(r"(?:_Static_assert|static_assert|StaticAssertDecl)\s*\(", declaration):
        return names
    for index, declarator in enumerate(split_top_level(declaration, ",")):
        name = _declarator_name(split_top_level(declarator, "=")[0], typed=index == 0)
        if name:
            names.add(name)
    return names


def header_declarations(code):
    """Collect declarations written in a header, without expanding macros."""
    text = DIRECTIVE.sub(" ", code)
    text = re.sub(r"\bPG_USED_FOR_ASSERTS_ONLY\b", " ", text)
    references = set()
    text = without_decl_attributes(text, keep_operands=True)
    declarations, names = strip_braces(text, references)
    return [without_decl_attributes(decl) for decl in declarations], names, references


def file_scope_tags(declarations, names):
    tags = set()
    for declaration in declarations:
        specifiers = without_decl_attributes(declaration)
        if match := re.match(r"\s*(?:[^\W\d]\w*\s+)*?" + tag_pattern(specifiers), specifiers):
            tags.add(match.group(1))
        if re.match(r"\s*(?:_Static_assert|static_assert|StaticAssertDecl)\s*\(", declaration):
            tags.update(expression_tags(declaration, names))
        else:
            for declarator in split_top_level(declaration, ","):
                tags.update(declarator_tags(declarator, names))
    return tags


def declarator_tags(declarator, names):
    """Bounds and initializers can declare tags; prototype parameters do not."""
    tags, start = set(), 0
    while suffix := re.search(r"[\[(=:]", declarator[start:]):
        char = suffix.group()
        at = start + suffix.start()
        if char in "=:":
            tags.update(expression_tags(declarator[at + 1:], names))
            break
        start = matching(declarator, at, char, "]" if char == "[" else ")")
        content = declarator[at + 1:start - 1]
        if char == "[" or re.search(r"\b(?:_Alignas|alignas|_Atomic|(?:__)?typeof(?:__|_unqual)?)\s*$", declarator[:at]):
            tags.update(expression_tags(content, names))
        elif (content.lstrip().startswith(("*", "("))
              or (re.match(rf"\s*{identifier_pattern(content)}\s*\[", content)
                  and _declarator_name(declarator) == _declarator_name(content, typed=False))):
            tags.update(declarator_tags(content, names))
    return tags


def expression_tags(expression, names):
    """Tags in type operands, excluding parameters of function pointer types."""
    nested = set()
    # Process the outermost construct first: a prototype hides its parameters,
    # while a record definition delegates member scopes to strip_braces.
    construct = re.compile(rf'(?P<definition>\b(?:struct|union|enum)(?:\s+{identifier_pattern(expression)})?\s*\{{)'
                           r'|\(\s*(?:\(\s*)*\*')
    chunks, start = [], 0
    while token := construct.search(expression, start):
        opener = token.start()
        if token.lastgroup == 'definition':
            end = matching(expression, token.end() - 1, '{', '}')
            _, declared = strip_braces(expression[opener:end] + ';', nested)
            names.update(declared)
            chunks.append(expression[start:opener] + ' int ')
            start = end
            continue
        end = matching(expression, opener, "(", ")")
        nested.update(expression_tags(expression[opener + 1:end - 1], names))
        chunks.append(expression[start:opener])
        after = expression[end:].lstrip()
        start = end
        # In an abstract type the pointer has no designator. (*fn)(args)
        # instead calls fn; declarations inside its arguments remain visible.
        inner = expression[opener + 1:end - 1]
        designator = re.match(r"[\s(*]*\*[\s(&*]*([^\W\d]\w*)", inner)
        if after.startswith("(") and (not designator or designator.group(1) in DECL_MODIFIERS):
            parameters = len(expression) - len(after)
            start = matching(expression, parameters, "(", ")")
    scan = "".join(chunks) + expression[start:]
    return nested | set(re.findall(tag_pattern(scan), scan))


def imported_tags(root, model_header, include_specs, wanted, visited, cache, *, stock=False):
    """Find already visible tags through local literal includes only.

    This resolves the distinction between an opaque tag first declared by
    an object declaration and a reference to a tag from an included header.
    """
    # Installed PostgreSQL headers are not the fork's checked-in headers.
    roots = (root / LAKE,) if stock else (root / "src/include", root / LAKE)
    allowed = tuple(path.resolve() for path in roots)
    imported = set()
    pending = [(model_header, include_specs)]
    while pending and wanted - imported:
        current, includes = pending.pop()
        for _, keyword, header, quoted in includes:
            if keyword == "include_next" or header is None:
                continue
            search = (current.parent, *roots) if quoted else roots
            for directory in search:
                target = os.path.join(directory, header)
                if not os.path.isfile(target):
                    continue
                resolved = Path(target).resolve()
                if not any(resolved.is_relative_to(base) for base in allowed):
                    break  # This existing header won; do not read a different file.
                path = Path(target)
                identity = (resolved, path.parent.resolve())
                if identity not in visited:
                    visited.add(identity)
                    if resolved not in cache:
                        text = resolved.read_text(encoding="utf-8-sig")
                        code = code_only(splice(text))
                        # Literal type fragments (e.g. inside sizeof) need not
                        # supply their own terminating semicolon.
                        _, _, references = header_declarations(code + '\n;')
                        cache[resolved] = references, tuple(file_scope_includes(text, code))
                    references, nested = cache[resolved]
                    imported.update(references & wanted)
                    pending.append((path, nested))
                break
    return imported


def tags_before_include(prefix):
    """Finish only the open delimiters, never a declaration after the include."""
    text = DIRECTIVE.sub(' ', prefix)
    closers = {'(': ')', '[': ']', '{': '}'}
    pending = []
    for char in text:
        if char in closers:
            pending.append(closers[char])
        elif pending and char == pending[-1]:
            pending.pop()
    _, _, references = header_declarations(text + ''.join(reversed(pending)) + ';')
    return references


def _model_names(root, *, builds=(False, True)):
    """Names read_planning.h declares, excluding directives and attributes."""
    path = root / LAKE / "read_planning.h"
    if path.is_symlink() or not path.is_file():
        return frozenset()
    text = path.read_text(encoding="utf-8-sig")
    code = code_only(splice(text))
    declarations, names, references = header_declarations(code)
    for declaration in declarations:
        names.update(_declared_names(declaration))
    wanted = references - names
    cache = {}
    for stock in builds:
        imported, visited = set(), {(path.resolve(), path.parent.resolve())}
        for spec in file_scope_includes(text, code):
            if not wanted - imported:
                break
            offset, _, _, _ = spec
            earlier = tags_before_include(code[:offset])
            imported.update(imported_tags(root, path, [spec], wanted - imported - earlier, visited, cache, stock=stock))
        names.update(wanted - imported)
    return frozenset(names)


def file_scope_includes(text, code):
    """Block-local includes contribute dependencies but not visible file tags."""
    statements = DIRECTIVE.sub(lambda match: ' ' * len(match.group()), code)
    # Record definitions do not introduce block scope for member tags.
    statements = without_decl_attributes(statements, preserve_offsets=True, keep_operands=True)
    braces = re.finditer(rf'(?P<record>\b(?:struct|union|enum)(?:\s+{identifier_pattern(statements)})?\s*\{{)'
                         r'|(?P<operand>\b(?:sizeof|_Alignof|alignof|__alignof__?|_Generic|(?:__)?typeof(?:__|_unqual)?|_Atomic|_Alignas|alignas)\s*\((?:\s*\()*)|[(){}]', statements)
    brace = next(braces, None)
    scopes = [True]
    for spec in includes_of(text, code):
        while brace and brace.start() < spec[0]:
            if brace.group().endswith(('{', '(')):
                if brace.lastgroup == 'operand':
                    scopes.extend([scopes[-1]] * brace.group().count('('))
                else:
                    # Grouping at the start of an array bound or after an
                    # arithmetic operator does not open a prototype scope.
                    grouped = (brace.group() == '(' and
                               statements[:brace.start()].rstrip().endswith(('[', '+', '-', '/', '%')))
                    scopes.append(scopes[-1] and (brace.lastgroup == 'record' or grouped))
            elif len(scopes) > 1:
                scopes.pop()
            brace = next(braces, None)
        if scopes[-1]:
            yield spec


def includes_of(text, code):
    """(offset, keyword, header, quoted) for each include in a file, in order. `header` is the
    name as written, or None when it cannot be read as one. It is
    read from the file's text, where literals are whole, at the place the
    spliced `code` maps to, with the file's own splices removed too: an
    include may be continued onto the next line, and a comment opened on its
    line may end below."""
    found = []
    for match in INCLUDE.finditer(code):
        rest = splice(text[raw_of(code, match.end()):])
        operand = INCLUDED.match(rest)
        header = None if operand is None else (operand.group(1) or operand.group(2))
        found.append((match.start("mark"), match.group("keyword"), header, bool(operand and operand.group(1))))
    return found


def traverses_directory(path, directory):
    """Walk an existing path, preserving traversal inside symlink targets."""
    root, *parts = Path(path).parts
    pending, current = deque(parts), Path(root)
    while pending:
        part = pending.popleft()
        if part == "..":
            current = current.parent
        else:
            child = current / part
            if child.is_symlink():
                # An absolute target's first component resets the base on join.
                pending.extendleft(reversed(child.readlink().parts))
            else:
                current = child
        if current.is_relative_to(directory):
            return True
    return False


def include_candidates(lake, root, header, quoted):
    """Resolve literal paths using the known Meson include-root order.

    Do not guess at arbitrary directories on the compiler's include path.
    """
    if quoted or os.path.isabs(header):
        yield os.path.join(lake, header)
    if not os.path.isabs(header):
        core_target = os.path.join(root, "src/include", header)
        if os.path.isfile(core_target):
            if (not Path(core_target).resolve().is_relative_to((root / 'src/include').resolve())
                    or traverses_directory(core_target, lake.resolve())):
                yield core_target
            return
        if not quoted:
            yield os.path.join(lake, header)


def check_includes(root, lake, sources, problems, *, stock=False):
    """The dependency rules. The model includes no face file, directly or
    through other lakehouse files. And an include's path either names one of
    the lakehouse directory's top-level files, by its own name or through the
    directory's own name, or names nothing that is there: only those files
    are read, so anything else the path leads to is refused."""
    lake = Path(os.path.abspath(lake))
    real_directory = os.path.realpath(lake)
    checkout_path = {lake, *lake.parents}
    graph = {}
    manifest = lake / 'stock/SHARED_SOURCES'
    # The manifest lists translation units, not the transitive include closure.
    roots = sources.keys()
    if stock and manifest.is_file():
        roots = dict.fromkeys([*manifest.read_text().split(), *SHARED]).keys()
    pending = deque(name for name in roots if name in sources)
    while pending:
        name = pending.popleft()
        if name in graph:
            continue
        text, code = sources[name]
        edges = []
        for offset, keyword, header, quoted in includes_of(text, code):
            if header is None:
                problems.append(f"{name}:{line_of(code, offset)}: includes something other than "
                                f"a quoted or bracketed header name; name the header")
                continue
            # The next include-directory search is intentionally not modeled.
            if keyword == "include_next":
                continue
            # Stock PGXS searches the lakehouse directory without this fork's
            # core headers. Keep the graphs separate: never chain edges across builds.
            candidates = ((os.path.join(lake, header),) if stock else
                          include_candidates(lake, Path(os.path.abspath(root)), header, quoted))
            for target in candidates:
                named = os.path.relpath(target, lake)
                if os.path.isfile(target):
                    if (named in sources
                            and os.path.realpath(target) == os.path.join(real_directory, named)
                            and not any(parent.is_symlink() for parent in Path(target).parents
                                        if parent not in checkout_path)):
                        edges.append(named)
                    else:
                        problems.append(f"{name}:{line_of(code, offset)}: includes {header}, which is "
                                        f"not one of the lakehouse directory's top-level files; this "
                                        f"check reads only those")
                    break
        graph[name] = edges
        pending.extend(edges)
    for start in SHARED:
        if start in sources:
            came_from = {start: None}
            queue = [start]
            while queue:
                name = queue.pop(0)
                for target in graph.get(name, []):
                    if target in came_from or target in SHARED:
                        continue				# the model's other file reports its own includes
                    came_from[target] = name
                    if target not in FACES and target not in FACE_HEADERS:
                        queue.append(target)
                        continue
                    chain = [target]
                    while chain[-1] != start:
                        chain.append(came_from[chain[-1]])
                    chain.reverse()
                    kind = "header" if target in FACE_HEADERS else "file"
                    if len(chain) == 2:
                        problems.append(f"{start}: includes face {kind} {target}")
                    else:
                        problems.append(f"{start}: includes face {kind} {target} through "
                                        f"{' -> '.join(chain[:-1])}")


def check(root):
    root = root.resolve()
    lake = root / LAKE
    problems = []
    sources = {}
    for path in sorted(lake.glob("*.c")) + sorted(lake.glob("*.h")):
        if path.is_symlink():
            problems.append(f"{path.name}: top-level lakehouse source is a symlink; only real files are read")
        elif path.is_file():
            text = path.read_text(encoding="utf-8-sig")
            # Trigraphs are interpreted before splices, comments and strings.
            for found in TRIGRAPH.finditer(text):
                problems.append(f"{path.name}:{line_of(text, found.start())}: a trigraph sequence; "
                                "names are read as written")
            spliced = splice(text)
            for offset, kind in dialect_tokens(spliced):
                problems.append(f"{path.name}:{line_of(spliced, offset)}: {kind}, which C11 "
                                "and C23 read differently; spell it portably")
            sources[path.name] = (text, code_only(spliced))
            check_renames(path.name, sources[path.name][1], spliced, problems)
    model_names = _model_names(root)

    for name in FACES:
        if name not in sources:
            problems.append(f"{name}: face planning file missing")
            continue
        check_face(name, sources[name][1], problems, model_names)

    registered = set()
    for name in sorted(sources):
        if not name.endswith(".c") or name in FACES or name in SHARED:
            continue
        check_other(name, sources[name][1], problems, registered, model_names)
    for site in sorted(set(PRICES_OTHER_WORK) - registered):
        problems.append(f"{site[0]}: {site[1]} is registered in PRICES_OTHER_WORK but prices "
                        f"nothing (or is gone); remove the entry")

    for name in sorted(sources):
        if name.endswith(".h"):
            check_header(name, sources[name][1], problems, model_names)

    for name in SHARED:
        if name not in sources:
            problems.append(f"{name}: shared read-planning module missing")
            continue
        if name.endswith(".c"):
            # The model's own file: it names cpu_operator_cost, so only the
            # macro and name-shape rules reach it. Its header is a header.
            check_name_shapes(name, sources[name][1], problems)
            check_macros(name, sources[name][1], problems, model_names, setters=False)

    check_includes(root, lake, sources, problems)
    stock_problems = []
    check_includes(root, lake, sources, stock_problems, stock=True)
    problems.extend(problem for problem in stock_problems if problem not in problems)
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=REPO)
    args = parser.parse_args(argv)
    problems = check(args.root)
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        print(f"{len(problems)} problems", file=sys.stderr)
        return 1
    print(f"read planning: {len(FACES)} faces use the shared model; "
          f"{len(PRICES_OTHER_WORK)} registered sites price other work")
    return 0


if __name__ == "__main__":
    sys.exit(main())
