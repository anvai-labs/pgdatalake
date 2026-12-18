"""Keep the lakehouse read-planning model in one place (read_planning.h).

Both faces of a lakehouse table, the foreign table (fdw_plan.c) and the
managed table (managed_scan.c), must size and cost a read through the shared
model, so that the same snapshot read gets the same plan on either face. This
check fails when:

  - a face's planning file, or any header in the lakehouse directory, names a
    core cost parameter (cpu_operator_cost, seq_page_cost, ...) or calls a
    core coster (cost_seqscan(), cost_qual_eval(), ...) in code: that is a
    scan cost of its own, possibly hidden behind a macro;
  - a face sets a path's cost from anything but the shared model: every
    assignment to startup_cost / total_cost, and the cost arguments of
    create_foreignscan_path, must read `cost.startup_cost` /
    `cost.total_cost`, and every function that does so must take that `cost`
    from the model: assign `cost = lakehouse_read_cost(...)` itself, or
    receive it as a `LakehouseReadCost cost` parameter.  No face builds a
    LakehouseReadCost by hand (an initializer, a compound literal or a member
    assignment), so a parameter can only carry the model's value;
  - a face's entry point stops going through the model: the sizing entry
    points must call lakehouse_read_size, and the path builders must call
    lakehouse_read_cost, lakehouse_read_partial_shape and
    lakehouse_read_cost_partial;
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

# costsize.h's planner cost settings, and its exported costers.
COST_PARAMETERS = re.compile(
    r"\b(seq_page_cost|random_page_cost|cpu_tuple_cost|cpu_index_tuple_cost|"
    r"cpu_operator_cost|parallel_tuple_cost|parallel_setup_cost|"
    r"recursive_worktable_factor|disable_cost)\b"
)
CORE_COSTERS = re.compile(r"\b(cost_[a-z_]+|get_restriction_qual_cost)\s*\(")
COST_ASSIGNMENT = re.compile(r"\b(startup_cost|total_cost)\s*=(?!=)\s*([^;]*);")
MODEL_COST = re.compile(r"^cost\.(startup_cost|total_cost)$")
MODEL_ASSIGNMENT = re.compile(r"\bcost\s*=\s*lakehouse_read_cost\s*\(")
MODEL_PARAMETER = re.compile(r"\bLakehouseReadCost\s+cost\b")
HAND_BUILT = re.compile(
    r"\bLakehouseReadCost\s+\w+\s*=\s*(?![\s]|lakehouse_read_cost\s*\()"
    r"|\(\s*LakehouseReadCost\s*\)\s*\{"
    r"|\bcost\.(startup_cost|total_cost)\s*=(?!=)"
)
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
    """Function definitions in PostgreSQL style (name at column 0): name -> (start, params, body)."""
    found = {}
    for match in DEFINITION.finditer(code):
        params_end = matching(code, match.end() - 1, "(", ")")
        rest = code[params_end:]
        stripped = rest.lstrip()
        if not stripped.startswith("{"):
            continue
        body_start = params_end + (len(rest) - len(stripped))
        found[match.group(1)] = (match.start(), code[match.end():params_end - 1],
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


def check_face(name, code, problems):
    for number, line in enumerate(code.splitlines(), 1):
        for pattern, what in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls")):
            match = pattern.search(line)
            if match:
                problems.append(
                    f"{name}:{number}: {what} {match.group(1)}; scan costs come "
                    f"from lakehouse_read_cost in {SHARED}"
                )

    for number, line in enumerate(code.splitlines(), 1):
        match = HAND_BUILT.search(line)
        if match:
            problems.append(
                f"{name}:{number}: builds a LakehouseReadCost by hand; only "
                f"lakehouse_read_cost ({SHARED}) makes one"
            )

    defined = functions(code)
    for function, (start, params, body) in defined.items():
        sets_cost = False
        for match in COST_ASSIGNMENT.finditer(body):
            sets_cost = True
            if not MODEL_COST.match(match.group(2).strip()):
                problems.append(
                    f"{name}:{line_of(code, start) + body.count(chr(10), 0, match.start())}: "
                    f"{function} sets {match.group(1)} from '{match.group(2).strip()}', "
                    f"not from the shared model's cost"
                )
        for match in FOREIGN_PATH_CALL.finditer(body):
            sets_cost = True
            args = call_arguments(body, match.start())
            # create_foreignscan_path(root, rel, target, rows, disabled_nodes,
            #                         startup_cost, total_cost, ...)
            costs = args[5:7] if len(args) >= 7 else args
            if costs != ["cost.startup_cost", "cost.total_cost"]:
                problems.append(
                    f"{name}:{line_of(code, start) + body.count(chr(10), 0, match.start())}: "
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
        body = defined[function][2]
        for call in calls:
            if not re.search(rf"\b{call}\s*\(", body):
                problems.append(f"{name}: {function} does not call {call} ({SHARED})")


def check(root):
    lake = root / LAKE
    problems = []
    for name in FACES:
        path = lake / name
        if not path.is_file():
            problems.append(f"{name}: face planning file missing")
            continue
        check_face(name, code_only(path.read_text()), problems)

    for header in sorted(lake.glob("*.h")):
        code = code_only(header.read_text())
        for number, line in enumerate(code.splitlines(), 1):
            for pattern, what in ((COST_PARAMETERS, "names"), (CORE_COSTERS, "calls")):
                match = pattern.search(line)
                if match:
                    problems.append(
                        f"{header.name}:{number}: {what} {match.group(1)}; a header "
                        f"must not carry a scan cost (use {SHARED})"
                    )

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
        return 1
    print(f"read planning: {len(FACES)} faces use the shared model")
    return 0


if __name__ == "__main__":
    sys.exit(main())
