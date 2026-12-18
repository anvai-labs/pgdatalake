"""Keep the lakehouse read-planning model in one place (read_planning.h).

Both faces of a lakehouse table, the foreign table (fdw_plan.c) and the
managed table (managed_scan.c), must size and cost a read through the shared
model, so that the same snapshot read gets the same plan on either face.

What this check is: a lexical tripwire over the C sources. It reads the text
(it does not compile it), ignores comments and literals, and fails when:

  - a face, or any lakehouse header, names a core cost setting (seq_page_cost,
    cpu_tuple_cost, ...) or calls a core coster. The costers are the cost_*,
    initial_cost_* and final_cost_* functions declared in core's
    src/include/optimizer/cost.h, so the list follows the tree;
  - a face builds a path with any core constructor (create_seqscan_path(),
    create_tidscan_path(), ...). The two a face may call have their own
    rules: create_foreignscan_path must be given cost.startup_cost and
    cost.total_cost, and create_foreign_upper_path, the count path's flat
    cost, exactly the pair registered in FLAT_PATH_COSTS;
  - a face writes a path cost in any way other than a plain `=` from the
    model's value. `*=`, `+=` and `++` count as writes. A path cost is a
    write to a member startup_cost or total_cost through `->` or `.` into
    the member that holds a path, a plan, a scan or a join, or through a
    variable the function declares as a Plan or as a type named `...Path`,
    `...Scan` or `...Join`, and anything the text does not show to be
    something else. A bookkeeping struct with a member of that name is not
    a path;
  - a face writes a LakehouseReadCost: a variable of that type is assigned
    only by `= lakehouse_read_cost(...)`, its members are never assigned, it
    is never initialized from anything else, and no compound literal of the
    type exists. The rule follows declarations of the type, so a local named
    `cost` of another type is not touched;
  - a face calls lakehouse_read_cost with anything but a relation's own
    `x->rows` and `x->pages`: the model's inputs are not adjusted per face;
  - a face's entry point stops going through the model, in its own live body.
    A call elsewhere in the file, or in dead code, does not count. Dead code
    is a conditional directive whose condition is a constant false (`#if 0`),
    the branch after the `#else` of one whose condition is a constant true,
    and the body of an `if`, `while` or `for` whose condition is a constant
    false (`0`, `false`, `0 == 1`, `!1`), braced or not.
    lakehouse_GetForeignRelSize and
    lakehouse_managed_rel_size must call lakehouse_read_size;
    lakehouse_GetForeignPaths and lakehouse_managed_set_rel_pathlist must
    call lakehouse_read_cost, lakehouse_read_partial_shape and
    lakehouse_read_cost_partial; lakehouse_managed_price_plain_reads must
    call lakehouse_read_cost;
  - a macro in a face or in a lakehouse header assigns a path cost, aliases
    one of the cost names (its body is just `total_cost`), pastes tokens
    (`##`), or, taking parameters, contains a compound assignment or an
    increment;
  - any other lakehouse source prices something (names a cost setting, calls
    a core coster, builds a path with a core constructor or writes a path
    cost) outside a function listed in PRICES_OTHER_WORK, or uses a cost
    token a listed function is not allowed, or at file scope. Each listed
    function's allowed tokens must all still be used, so the registry stays
    exact;
  - read_planning.c or read_planning.h includes a face's header, in the
    quoted or the angle-bracket form (dependencies point from the faces to
    the model, never back).

What it is not: a proof. Text cannot see through a pointer or memcpy to a
cost, a name built at run time, a macro that expands into another file's
macro, or code reached by an edit to a core header (which the core allowlist
guards separately). It reads a condition only when it is constant: one that
names anything (`0 && x`, `sizeof(int) == 0`) is live text to it, and so are
an `#ifdef` and code that control flow makes unreachable (an early return, a
goto). It also finds a function by PostgreSQL's layout (the
name at the start of a line, the brace after the parameters), which the
pre-commit pgindent check enforces. The behavioural proof of the model is in
the tests: managed_fdw_parity (regress) and read-planning-check.py (CI) hold
both faces to the model's numbers.
"""

import argparse
import ast
from pathlib import Path
import re
import sys


REPO = Path(__file__).resolve().parents[1]
LAKE = Path("src/backend/access/lakehouse")
COST_HEADER = Path("src/include/optimizer/cost.h")
SHARED = ("read_planning.c", "read_planning.h")
FACE_HEADERS = ("lakehouse_fdw.h", "lakehouse_tableam.h")
MODEL = "lakehouse_read_cost"
COST_FIELDS = ("startup_cost", "total_cost")


def _core_costers():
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
    return re.compile(r"\b(" + "|".join(names) + r")\s*\(")


CORE_COSTERS = _core_costers()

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
    ("planner_rewrites.c", "cte_work_cost"): (
        "a CTE's sort and spool, priced by core's cost_sort and cost_material",
        ("cost_sort", "cost_material", "cpu_tuple_cost")),
}

COST_PARAMETERS = re.compile(
    r"\b(seq_page_cost|random_page_cost|cpu_tuple_cost|cpu_index_tuple_cost|"
    r"cpu_operator_cost|parallel_tuple_cost|parallel_setup_cost|"
    r"recursive_worktable_factor|disable_cost)\b"
)
PATH_CONSTRUCTOR = re.compile(r"\b(create_[a-z_]+_path)\s*\(")
# A write to a member named startup_cost or total_cost, through -> or '.'.
COST_WRITE = re.compile(
    r"(?:->\s*|\.\s*)(startup_cost|total_cost)\s*"
    r"(?:([-+*/%]?=)(?!=)\s*([^;]*);?|(\+\+|--))"
    r"|(\+\+|--)\s*[\w.>\-\[\]]*?(?:->\s*|\.\s*)(startup_cost|total_cost)\b",
    re.S)
READ_COST_DECL = re.compile(r"\bLakehouseReadCost\s+(\w+)")
BAD_INIT = re.compile(r"\bLakehouseReadCost\s+\w+\s*=(?!=)(?!\s*" + MODEL + r"\s*\()")
COMPOUND_LITERAL = re.compile(r"\(\s*LakehouseReadCost\s*\)\s*\{")
MODEL_CALL = re.compile(r"\s*" + MODEL + r"\s*\(")
MACRO = re.compile(r"^[ \t]*#[ \t]*define\b(?:[^\n\\]|\\.)*", re.M | re.S)
DIRECTIVE = re.compile(r"^[ \t]*#[^\n]*(?:\\\n[^\n]*)*", re.M)
CONDITIONAL = re.compile(r"^[ \t]*#[ \t]*(if|ifdef|ifndef|elif|else|endif)\b([^\n]*)", re.M)
CONDITION = re.compile(r"\b(if|while)\s*\(")
FOR = re.compile(r"\b(for)\s*\(")
INCLUDE = re.compile(r'^[ \t]*#[ \t]*include\s*[<"]([^>"]+)[>"]', re.M)
# A declaration: a type name, an optional star, a variable, then one of these.
# Each name is a whole word: `note;` is not a type `not` and a variable `e`.
DECLARATION = re.compile(r"(?<![\w.>])([A-Za-z_]\w*)\b\s*\*?\s*([A-Za-z_]\w*)\s*(?=[=;,)\[])")
# A path, a plan, a scan or a join: in the name of a type or of the member
# that holds it.
PATH_LIKE = ("Path", "Plan", "Scan", "Join")
PATH_LIKE_LOWER = tuple(word.lower() for word in PATH_LIKE)
# A variable followed by nothing but member links and subscripts.
CHAIN = re.compile(r"\s*(?:[A-Za-z_]\w*)?\s*(?:(?:->|\.)\s*[A-Za-z_]\w+\s*|\[\s*[^\]]*\]\s*)*")
OPERATORS = (ast.And, ast.Or, ast.Not, ast.USub, ast.UAdd, ast.Invert, ast.Add, ast.Sub,
             ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.BitAnd, ast.BitOr, ast.BitXor,
             ast.LShift, ast.RShift, ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE)
TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'',
    re.DOTALL,
)
# A function definition: the name, at the start of its line or after its
# return type on the same line, then the parameters, then the brace.
DEFINITION = re.compile(r"(?m)^[ \t]*(?:[A-Za-z_][\w \t]*?[\* \t]+)?([A-Za-z_]\w*)[ \t]*\(")
NOT_FUNCTIONS = {"if", "while", "for", "switch", "return", "sizeof", "else", "do", "case",
                 "foreach", "foreach_int", "foreach_ptr", "foreach_node"}


def code_only(text):
    """Blank out comments and literals, keeping line numbers."""
    return TOKEN.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def blank(text, start, end):
    return text[:start] + re.sub(r"[^\n]", " ", text[start:end]) + text[end:]


def line_of(code, offset):
    return code.count("\n", 0, offset) + 1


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


def constant(expression):
    """The value of a condition built only from integer literals, true and
    false, parentheses, and comparison, boolean and arithmetic operators.
    None when it names anything: an identifier, a call, a sizeof."""
    text = re.sub(r"\btrue\b", "True", expression)
    text = re.sub(r"\bfalse\b", "False", text)
    text = re.sub(r"(?<=\d)[uUlL]+\b", "", text)          # a literal's suffix
    text = text.replace("&&", " and ").replace("||", " or ")
    text = re.sub(r"!(?!=)", " not ", text)
    bare = re.sub(r"\b0[xX][0-9a-fA-F]+\b", "", text)
    bare = re.sub(r"\b(?:True|False|and|or|not)\b", "", bare)
    if re.search(r"[A-Za-z_]", bare):
        return None
    try:
        tree = ast.parse(text.strip(), mode="eval")
        value = eval(compile(tree, "<condition>", "eval"), {"__builtins__": {}}, {})
    except (SyntaxError, ValueError, ZeroDivisionError, TypeError):
        return None
    for node in ast.walk(tree):
        if isinstance(node, (ast.boolop, ast.operator, ast.unaryop, ast.cmpop)):
            continue							# an operator, checked with its node
        if isinstance(node, (ast.BoolOp, ast.UnaryOp)):
            if not isinstance(node.op, OPERATORS):
                return None
        elif isinstance(node, ast.BinOp):
            if not isinstance(node.op, OPERATORS):
                return None
        elif isinstance(node, ast.Compare):
            if any(not isinstance(op, OPERATORS) for op in node.ops):
                return None
        elif isinstance(node, ast.Constant):
            if not isinstance(node.value, (int, bool)):
                return None
        elif not isinstance(node, ast.Expression):
            return None
    return bool(value)


def blank_dead_directives(code):
    """Blank the lines of every conditional-directive branch that cannot run:
    after an `#if` whose condition is a constant false, and after the `#else`
    of one whose condition is a constant true."""
    lines = code.split("\n")
    live = []
    stack = []							# per open directive: parent live, a branch surely taken, this live
    for line in lines:
        directive = CONDITIONAL.match(line)
        if directive:
            kind, rest = directive.group(1), directive.group(2)
            if kind in ("if", "ifdef", "ifndef"):
                parent = all(entry[2] for entry in stack)
                value = constant(rest) if kind == "if" else None
                stack.append([parent, value is True, parent if value is None else value])
            elif stack:
                parent, taken, _ = stack[-1]
                if kind == "elif":
                    value = constant(rest) if parent and not taken else None
                    stack[-1][2] = parent and not taken and (value is None or value)
                    stack[-1][1] = taken or value is True
                elif kind == "else":
                    stack[-1][2] = parent and not taken
                    stack[-1][1] = True
                else:					# endif
                    stack.pop()
        live.append(all(entry[2] for entry in stack))
    return "\n".join(line if runs else re.sub(r"[^\n]", " ", line)
                     for line, runs in zip(lines, live))


def split_top_level(text, separator):
    """`text` cut at each `separator` that sits outside every bracket."""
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
    parts.append(current)
    return parts


def statement_end(code, start):
    """Offset just past the statement that starts at `start`."""
    if code[start] == "{":
        return matching(code, start, "{", "}")
    depth = 0
    for index in range(start, len(code)):
        if code[index] in "([{":
            depth += 1
        elif code[index] in ")]}":
            depth -= 1
        elif code[index] == ";" and depth == 0:
            return index + 1
    return len(code)


def blank_dead_statements(code):
    """Blank the body of every `if`, `while` and `for` whose condition is a
    constant false, braced or not. A `do` statement's body runs once: its
    `while (0)` is left alone. The conditions are visited from the end, so
    that blanking a body moves nothing an earlier one refers to."""
    conditions = sorted(list(CONDITION.finditer(code)) + list(FOR.finditer(code)),
                        key=lambda match: match.start(), reverse=True)
    for match in conditions:
        open_paren = match.end() - 1
        close = matching(code, open_paren, "(", ")") - 1
        condition = code[open_paren + 1:close]
        if match.group(1) == "for":
            header = split_top_level(condition, ";")
            if len(header) != 3:
                continue
            condition = header[1]
        elif match.group(1) == "while" and code[:match.start()].rstrip().endswith("}"):
            continue						# the tail of a do statement
        if constant(condition) is not False:
            continue
        start = close + 1 + (len(code[close + 1:]) - len(code[close + 1:].lstrip()))
        if start < len(code):
            code = blank(code, start, statement_end(code, start))
    return code


def without_dead_code(code):
    """Blank the code that cannot run (see `constant`)."""
    return blank_dead_statements(blank_dead_directives(code))


def functions(code):
    """Function definitions in PostgreSQL layout:
    name -> (start, end, params, body start, body).  `start`..`end` covers the
    definition from its name to its closing brace."""
    code = DIRECTIVE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), code)
    found = {}
    for match in DEFINITION.finditer(code):
        name = match.group(1)
        if name in NOT_FUNCTIONS:
            continue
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
    member = r"(?:->\s*|\.\s*)(?:startup_cost|total_cost)\b"
    return re.compile(
        rf"(?<![\w.>\-]){variable}\s*([-+*/%]?=)(?!=)"					# 1: = or op=
        rf"|(?<![\w.>\-]){variable}\s*(\+\+|--)"						# 2: post-increment
        rf"|(\+\+|--)\s*{variable}\b(?!\s*(?:->|\.|\[|\())"				# 3: pre-increment
        rf"|(?<![\w.>\-]){variable}\s*{member}\s*(?:[-+*/%]?=)(?!=)"	# a member assigned
        rf"|(\+\+|--)\s*{variable}\s*{member}")							# 4: a member incremented


def declared_types(text):
    """The variables a function declares, each with every type name it is
    declared with in that function."""
    types = {}
    for type_name, variable in DECLARATION.findall(text):
        types.setdefault(variable, []).append(type_name)
    return types


def where_it_declares(params, body):
    """A function's parameters and its body, as text to read declarations
    from. The closing parenthesis is put back, so that the last parameter
    does not run into the body's brace."""
    return params + ")\n" + body


def writes_path_or_plan(code, offset, types):
    """Whether the cost-member write at `offset` is made into a path or a
    plan: through the member that holds one (a path, a plan, a scan or a
    join), or through a variable this function declares as one. Anything the
    text does not show to be something else counts."""
    start = max(code.rfind(char, 0, offset) for char in ";{}") + 1
    prefix = code[start:offset].strip()
    if not CHAIN.fullmatch(prefix):
        return True					# a cast, a call, an index: nothing says this is not a path
    links = re.findall(r"(?:->|\.)\s*([A-Za-z_]\w*)", prefix)
    if links and any(word in links[-1].lower() for word in PATH_LIKE_LOWER):
        return True					# cpath->path, cscan->scan.plan, rel->cheapest_total_path
    base = re.match(r"\s*([A-Za-z_]\w*)", prefix)
    declared = types.get(base.group(1)) if base else None
    if not declared:
        return True					# not a variable this function declares
    return any(type_name == "Plan" or type_name.endswith(PATH_LIKE)
               for type_name in declared)


def pricing_tokens(code, types=None):
    """Every place `code` prices something: (offset, kind, token). With
    `types`, a cost member written through something that is neither a path
    nor a plan is not a write."""
    tokens = []
    for pattern, kind in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls"),
                          (PATH_CONSTRUCTOR, "builds")):
        tokens += [(m.start(), kind, m.group(1)) for m in pattern.finditer(code)]
    tokens += [(m.start(), "writes", "path cost write") for m in COST_WRITE.finditer(code)
               if types is None or writes_path_or_plan(code, m.start(), types)]
    return sorted(tokens)


def check_macros(name, code, problems):
    for macro in MACRO.finditer(code):
        text = macro.group(0)
        line = line_of(code, macro.start())
        _, parameters, body = re.search(r"\bdefine\s+(\w+)(\([^)]*\))?(.*)", text,
                                           re.S).groups()
        where = f"{name}:{line}"
        if COST_WRITE.search(text):
            problems.append(f"{where}: a macro assigns a path cost; read costs come from "
                            f"{MODEL} in read_planning.c")
        if "##" in text:
            problems.append(f"{where}: a macro pastes tokens; a cost name cannot be "
                            f"assembled here")
        if re.fullmatch(r"[\s()\d]*(?:startup_cost|total_cost|cost)[\s()]*", body):
            problems.append(f"{where}: a macro aliases a cost name")
        if parameters and re.search(r"[-+*/%]=|\+\+|--", body):
            problems.append(f"{where}: a macro that takes parameters contains a compound "
                            f"assignment or an increment")


def declared_model_values(code, found, offset):
    """Names declared LakehouseReadCost in the functions enclosing `offset`."""
    names = set()
    for start, end, params, _, body in found.values():
        if start <= offset < end:
            names.update(READ_COST_DECL.findall(params + body))
    return names


def check_face(name, code, problems):
    for number, line in enumerate(code.splitlines(), 1):
        for pattern, what in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls")):
            match = pattern.search(line)
            if match:
                problems.append(f"{name}:{number}: {what} {match.group(1)}; read costs "
                                f"come from {MODEL} in read_planning.c")
    check_macros(name, code, problems)

    found = functions(code)
    for match in PATH_CONSTRUCTOR.finditer(code):
        constructor = match.group(1)
        line = line_of(code, match.start())
        args = call_arguments(code, match.start())
        if constructor == "create_foreignscan_path":
            # create_foreignscan_path(root, rel, target, rows, disabled_nodes,
            #                         startup_cost, total_cost, ...)
            values = declared_model_values(code, found, match.start())
            costs = args[5:7]
            sources = [re.fullmatch(r"(\w+)\.(startup_cost|total_cost)", cost) for cost in costs]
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

    spans = [(start, end, declared_types(where_it_declares(params, body)))
             for start, end, params, _, body in found.values()]
    for match in COST_WRITE.finditer(code):
        enclosing = {}
        for start, end, types in spans:
            if start <= match.start() < end:
                for variable, names in types.items():
                    enclosing.setdefault(variable, []).extend(names)
        if not writes_path_or_plan(code, match.start(), enclosing):
            continue
        field = match.group(1) or match.group(6)
        operator = match.group(2) or match.group(4) or match.group(5)
        line = line_of(code, match.start())
        if operator != "=":
            problems.append(f"{name}:{line}: changes {field} with '{operator}'; a path "
                            f"cost is set once, from the model's cost")
            continue
        value = " ".join(match.group(3).split()).rstrip(";").strip()
        source = re.fullmatch(r"(\w+)\.(startup_cost|total_cost)", value)
        if not source or source.group(2) != field:
            problems.append(f"{name}:{line}: sets {field} from '{value}', not from the "
                            f"model's cost")
        elif source.group(1) not in declared_model_values(code, found, match.start()):
            problems.append(f"{name}:{line}: sets {field} from '{value}', but "
                            f"{source.group(1)} is no LakehouseReadCost this function "
                            f"takes from the model")

    for match in list(BAD_INIT.finditer(code)) + list(COMPOUND_LITERAL.finditer(code)):
        problems.append(f"{name}:{line_of(code, match.start())}: builds a "
                        f"LakehouseReadCost by hand; only {MODEL} (read_planning.c) "
                        f"makes one")
    for function, (_, _, params, _, body) in found.items():
        for variable in set(READ_COST_DECL.findall(params + body)):
            for write in writes_to(variable).finditer(params + body):
                made = write.group(1) == "=" and MODEL_CALL.match(params + body, write.end())
                if not made:
                    problems.append(
                        f"{function}: writes {variable} ('{' '.join(write.group(0).split())}'), and "
                        f"a LakehouseReadCost is assigned only by = {MODEL}(...)")

    for match in re.finditer(rf"\b{MODEL}\s*\(", code):
        args = call_arguments(code, match.start())
        rows = re.fullmatch(r"(\w+)->rows", args[0]) if args else None
        pages = re.fullmatch(r"(\w+)->pages", args[1]) if len(args) > 1 else None
        if not (len(args) == 2 and rows and pages and rows.group(1) == pages.group(1)):
            problems.append(f"{name}:{line_of(code, match.start())}: calls {MODEL} with "
                            f"{args}, not a relation's own x->rows and x->pages")

    for function, calls in ENTRY_POINTS[name].items():
        if function not in found:
            problems.append(f"{name}: entry point {function} not found")
            continue
        for call in calls:
            if not re.search(rf"\b{call}\s*\(", found[function][4]):
                problems.append(f"{name}: {function} does not call {call} (read_planning.c)")


def params_of(function, found):
    """The parameters and the body of `function`, where its variables are declared."""
    _, _, params, _, body = found[function]
    return where_it_declares(params, body)


def check_other(name, code, problems, registered):
    for macro in MACRO.finditer(code):
        if COST_WRITE.search(macro.group(0)):
            problems.append(f"{name}:{line_of(code, macro.start())}: a macro assigns a "
                            f"path cost; read costs come from {MODEL} in read_planning.c")
    found = functions(code)
    rest = code
    for function, (start, end, _, body_start, body) in found.items():
        tokens = pricing_tokens(body, declared_types(params_of(function, found)))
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
    for offset, kind, token in pricing_tokens(rest):
        problems.append(f"{name}:{line_of(code, offset)}: {kind} {token} at file scope; "
                        f"a read's cost comes from {MODEL}")


def check(root):
    lake = root / LAKE
    problems = []
    for name in FACES:
        path = lake / name
        if not path.is_file():
            problems.append(f"{name}: face planning file missing")
            continue
        check_face(name, without_dead_code(code_only(path.read_text())), problems)

    registered = set()
    for source in sorted(lake.glob("*.c")):
        if source.name in FACES or source.name in SHARED:
            continue
        check_other(source.name, without_dead_code(code_only(source.read_text())), problems,
                    registered)
    for site in sorted(set(PRICES_OTHER_WORK) - registered):
        problems.append(f"{site[0]}: {site[1]} is registered in PRICES_OTHER_WORK but prices "
                        f"nothing (or is gone); remove the entry")

    for header in sorted(lake.glob("*.h")):
        code = without_dead_code(code_only(header.read_text()))
        for number, line in enumerate(code.splitlines(), 1):
            for pattern, what in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls")):
                match = pattern.search(line)
                if match:
                    problems.append(f"{header.name}:{number}: {what} {match.group(1)}; a "
                                    f"header must not carry a scan cost (use read_planning.c)")
        check_macros(header.name, code, problems)

    for name in SHARED:
        shared = lake / name
        if not shared.is_file():
            problems.append(f"{name}: shared read-planning module missing")
            continue
        for header in INCLUDE.findall(shared.read_text()):
            if header in FACE_HEADERS:
                problems.append(f"{name}: includes face header {header}")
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
