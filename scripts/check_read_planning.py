"""Keep the lakehouse read-planning model in one place (read_planning.h).

Both faces of a lakehouse table, the foreign table (fdw_plan.c) and the
managed table (managed_scan.c), must size and cost a read through the shared
model, so that the same snapshot read gets the same plan on either face. This
check fails when:

  - a face's planning file, or any lakehouse header, names a core cost
    setting (cpu_operator_cost, seq_page_cost, ...) or calls a core coster
    (cost_seqscan(), cost_qual_eval(), ...) in code: that is a scan cost of
    its own, possibly hidden behind a macro;
  - a face sets a path's cost from anything but the shared model: every
    assignment to startup_cost / total_cost must be a plain `=` from
    `cost.startup_cost` / `cost.total_cost` (no `*=`, `+=`, `++`, ...), and so
    must the cost arguments of create_foreignscan_path;
  - a function that sets a path cost does not take that `cost` from the
    model: it must assign `cost = lakehouse_read_cost(...)` itself, or
    receive it as a `LakehouseReadCost cost` parameter;
  - a face changes a cost after the model made it, or builds one by hand:
    every assignment to `cost` must be `lakehouse_read_cost(...)`, no
    `cost.startup_cost` / `cost.total_cost` member is ever assigned, and no
    LakehouseReadCost is initialized from anything else or written as a
    compound literal;
  - a macro, in a face or any lakehouse header, assigns a path cost;
  - a face's entry point stops going through the model: the sizing entry
    points must call lakehouse_read_size, and the path builders must call
    lakehouse_read_cost, lakehouse_read_partial_shape and
    lakehouse_read_cost_partial, each in its own body;
  - any other lakehouse source prices something (names a cost setting, calls
    a core coster, or assigns a path cost) in a function that is not in the
    reviewed registry PRICES_OTHER_WORK below: a new cost site anywhere in
    the extension is a decision, made by adding it there;
  - a registry entry no longer prices anything (the registry stays exact);
  - the shared module includes a face's header (dependencies point from the
    faces to the model, never back).

Comments and string literals are ignored, so a face may explain the model.
The check is lexical: it reads the C sources, it does not compile them.
"""

import argparse
from pathlib import Path
import re
import sys


LAKE = Path("src/backend/access/lakehouse")
SHARED = "read_planning.c"
FACE_HEADERS = ("lakehouse_fdw.h", "lakehouse_tableam.h")

# Per face: the functions that must go through the model, and the model calls
# each must make.
ENTRY_POINTS = {
    "fdw_plan.c": {
        "lakehouse_GetForeignRelSize": ("lakehouse_read_size",),
        "lakehouse_GetForeignPaths": (
            "lakehouse_read_cost",
            "lakehouse_read_partial_shape",
            "lakehouse_read_cost_partial",
        ),
    },
    "managed_scan.c": {
        "lakehouse_managed_rel_size": ("lakehouse_read_size",),
        "lakehouse_managed_set_rel_pathlist": (
            "lakehouse_read_cost",
            "lakehouse_read_partial_shape",
            "lakehouse_read_cost_partial",
        ),
        "lakehouse_managed_price_plain_reads": ("lakehouse_read_cost",),
    },
}
FACES = tuple(ENTRY_POINTS)

# Functions outside the faces that price work which is not a read of a lakehouse
# relation.  Each was reviewed; add one only with the same care.
PRICES_OTHER_WORK = {
    ("grouped_membership.c", "lakehouse_estimate_group_paths"):
        "a grouping path's projection cost over its estimated rows",
    ("grouped_membership.c", "prefer_grouping"):
        "the producer's comparisons and output, beside the read it prices "
        "with lakehouse_read_cost",
    ("planner_rewrites.c", "cte_work_cost"):
        "a CTE's sort and spool, priced by core's cost_sort/cost_material",
}

# costsize.h's planner cost settings, and its exported costers.
COST_PARAMETERS = re.compile(
    r"\b(seq_page_cost|random_page_cost|cpu_tuple_cost|cpu_index_tuple_cost|"
    r"cpu_operator_cost|parallel_tuple_cost|parallel_setup_cost|"
    r"recursive_worktable_factor|disable_cost)\b"
)
CORE_COSTERS = re.compile(r"\b(cost_[a-z_]+|get_restriction_qual_cost)\s*\(")
# Any write to a path cost: `=`, a compound operator, or an increment.
COST_WRITE = re.compile(
    r"\b(startup_cost|total_cost)\s*(?:([-+*/%]?=)(?!=)\s*([^;]*);?|(\+\+|--))"
    r"|(\+\+|--)\s*[\w.>\-]*\b(startup_cost|total_cost)\b",
    re.S,
)
MODEL_COST = re.compile(r"^cost\.(startup_cost|total_cost)$")
MODEL_ASSIGNMENT = re.compile(r"\bcost\s*=(?!=)\s*lakehouse_read_cost\s*\(")
MODEL_PARAMETER = re.compile(r"\bLakehouseReadCost\s+cost\b")
MODEL_CALL_FOLLOWS = re.compile(r"\s*lakehouse_read_cost\s*\(")
# Writes to the `cost` variable itself (not a member of something else).
COST_VARIABLE_WRITE = re.compile(
    r"(?<![\w.>])cost\s*(?:([-+*/%]?=)(?!=)|(\+\+|--))|(\+\+|--)\s*cost\b(?!\s*[.\[])"
)
HAND_BUILT = re.compile(
    r"\bLakehouseReadCost\s+\w+\s*=(?!=)(?!\s*lakehouse_read_cost\s*\()"
    r"|\(\s*LakehouseReadCost\s*\)\s*\{"
    r"|\bcost\s*\.\s*(startup_cost|total_cost)\s*(?:[-+*/%]?=(?!=)|\+\+|--)"
    r"|(\+\+|--)\s*cost\s*\.\s*(startup_cost|total_cost)\b",
    re.S,
)
MACRO = re.compile(r"^[ \t]*#[ \t]*define\b(?:[^\n\\]|\\.)*", re.M | re.S)
FOREIGN_PATH_CALL = re.compile(r"\bcreate_foreignscan_path\s*\(")
TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'',
    re.DOTALL,
)
DEFINITION = re.compile(r"^([A-Za-z_][A-Za-z_0-9]*)\s*\(", re.M)


def code_only(text):
    """Blank out comments and literals, keeping line numbers."""
    return TOKEN.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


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


def functions(code):
    """Function definitions in PostgreSQL style (name at column 0):
    name -> (offset of the name, parameter text, offset of the body, body)."""
    found = {}
    for match in DEFINITION.finditer(code):
        params_end = matching(code, match.end() - 1, "(", ")")
        rest = code[params_end:]
        stripped = rest.lstrip()
        if not stripped.startswith("{"):
            continue
        body_start = params_end + (len(rest) - len(stripped))
        found[match.group(1)] = (match.start(), code[match.end():params_end - 1], body_start,
                                 code[body_start:matching(code, body_start, "{", "}")])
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
            args.append(current.strip())
            current = ""
        else:
            current += char
    args.append(current.strip())
    return args


def names_or_calls(name, code, problems, advice):
    for number, line in enumerate(code.splitlines(), 1):
        for pattern, what in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls")):
            match = pattern.search(line)
            if match:
                problems.append(f"{name}:{number}: {what} {match.group(1)}; {advice}")


def macro_writes(name, code, problems):
    for macro in MACRO.finditer(code):
        if COST_WRITE.search(macro.group(0)):
            problems.append(
                f"{name}:{line_of(code, macro.start())}: a macro assigns a path cost; "
                f"read costs come from lakehouse_read_cost in {SHARED}"
            )


def prices(body):
    return bool(COST_PARAMETERS.search(body) or CORE_COSTERS.search(body)
                or COST_WRITE.search(body))


def check_face(name, code, problems):
    names_or_calls(name, code, problems,
                   f"scan costs come from lakehouse_read_cost in {SHARED}")
    macro_writes(name, code, problems)

    for match in HAND_BUILT.finditer(code):
        problems.append(
            f"{name}:{line_of(code, match.start())}: builds or changes a "
            f"LakehouseReadCost by hand; only lakehouse_read_cost ({SHARED}) makes one"
        )
    for match in COST_VARIABLE_WRITE.finditer(code):
        if match.group(1) == "=" and MODEL_CALL_FOLLOWS.match(code, match.end()):
            continue
        problems.append(
            f"{name}:{line_of(code, match.start())}: assigns cost from something "
            f"other than lakehouse_read_cost ({SHARED})"
        )

    defined = functions(code)
    for function, (_, params, body_start, body) in defined.items():
        sets_cost = False
        for match in COST_WRITE.finditer(body):
            sets_cost = True
            line = line_of(code, body_start + match.start())
            operator = match.group(2)
            if operator != "=":
                field = match.group(1) or match.group(6)
                problems.append(
                    f"{name}:{line}: {function} changes {field} with "
                    f"'{operator or match.group(4) or match.group(5)}'; a path cost is set "
                    f"once, from the shared model's cost"
                )
            elif not MODEL_COST.match(match.group(3).strip()):
                problems.append(
                    f"{name}:{line}: {function} sets {match.group(1)} from "
                    f"'{' '.join(match.group(3).split())}', not from the shared model's cost"
                )
        for match in FOREIGN_PATH_CALL.finditer(body):
            sets_cost = True
            args = call_arguments(body, match.start())
            # create_foreignscan_path(root, rel, target, rows, disabled_nodes,
            #                         startup_cost, total_cost, ...)
            costs = args[5:7] if len(args) >= 7 else args
            if costs != ["cost.startup_cost", "cost.total_cost"]:
                problems.append(
                    f"{name}:{line_of(code, body_start + match.start())}: "
                    f"{function} passes create_foreignscan_path costs {costs}, "
                    f"not the shared model's cost"
                )
        if sets_cost and not (MODEL_ASSIGNMENT.search(body) or MODEL_PARAMETER.search(params)):
            problems.append(
                f"{name}: {function} sets a path cost without taking cost from "
                f"lakehouse_read_cost (assigned, or a LakehouseReadCost cost parameter)"
            )

    for function, calls in ENTRY_POINTS[name].items():
        if function not in defined:
            problems.append(f"{name}: entry point {function} not found")
            continue
        body = defined[function][3]
        for call in calls:
            if not re.search(rf"\b{call}\s*\(", body):
                problems.append(f"{name}: {function} does not call {call} ({SHARED})")


def check_other(name, code, problems, registered):
    macro_writes(name, code, problems)
    for function, (start, _, _, body) in functions(code).items():
        if not prices(body):
            continue
        if (name, function) in PRICES_OTHER_WORK:
            registered.add((name, function))
            continue
        problems.append(
            f"{name}:{line_of(code, start)}: {function} prices work outside the read "
            f"model; a read's cost comes from lakehouse_read_cost ({SHARED}), and other "
            f"work is registered in PRICES_OTHER_WORK (scripts/check_read_planning.py)"
        )


def check(root):
    lake = root / LAKE
    problems = []
    for name in FACES:
        path = lake / name
        if not path.is_file():
            problems.append(f"{name}: face planning file missing")
            continue
        check_face(name, code_only(path.read_text()), problems)

    registered = set()
    for source in sorted(lake.glob("*.c")):
        if source.name in FACES or source.name == SHARED:
            continue
        check_other(source.name, code_only(source.read_text()), problems, registered)
    for site in sorted(set(PRICES_OTHER_WORK) - registered):
        if (lake / site[0]).is_file():
            problems.append(
                f"{site[0]}: {site[1]} is registered in PRICES_OTHER_WORK but prices "
                f"nothing (or is gone); remove the entry"
            )

    for header in sorted(lake.glob("*.h")):
        code = code_only(header.read_text())
        names_or_calls(header.name, code, problems,
                       f"a header must not carry a scan cost (use {SHARED})")
        macro_writes(header.name, code, problems)

    shared = lake / SHARED
    if not shared.is_file():
        problems.append(f"{SHARED}: shared read-planning module missing")
    else:
        includes = re.findall(r'^\s*#\s*include\s+"([^"]+)"', shared.read_text(), re.M)
        for header in FACE_HEADERS:
            if header in includes:
                problems.append(f"{SHARED}: includes face header {header}")
    return problems


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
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
