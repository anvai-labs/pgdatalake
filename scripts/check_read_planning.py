"""Keep the lakehouse read-planning model in one place (read_planning.h).

Both faces of a lakehouse table, the foreign table (fdw_plan.c) and the
managed table (managed_scan.c), must size and cost a read through the shared
model, so that the same snapshot read gets the same plan on either face. This
check fails when:

  - a face's planning file names a core cost parameter (cpu_operator_cost,
    cpu_tuple_cost, seq_page_cost, random_page_cost) in code: that is a scan
    cost formula of its own;
  - a face's planning file stops calling the shared cost model
    (lakehouse_read_cost) or the shared sizing template (lakehouse_read_size);
  - the shared module includes a face's header (dependencies point from the
    faces to the model, never back).

Comments and string literals are ignored, so a face may explain the model.
"""

import argparse
from pathlib import Path
import re
import sys


LAKE = Path("src/backend/access/lakehouse")
FACES = ("fdw_plan.c", "managed_scan.c")
SHARED = "read_planning.c"
FACE_HEADERS = ("lakehouse_fdw.h", "lakehouse_tableam.h")
COST_PARAMETERS = re.compile(
    r"\b(cpu_operator_cost|cpu_tuple_cost|seq_page_cost|random_page_cost)\b"
)
REQUIRED_CALLS = ("lakehouse_read_cost", "lakehouse_read_size")
TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'',
    re.DOTALL,
)


def code_only(text):
    """Blank out comments and literals, keeping line numbers."""
    return TOKEN.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def check(root):
    lake = root / LAKE
    problems = []
    for name in FACES:
        path = lake / name
        if not path.is_file():
            problems.append(f"{name}: face planning file missing")
            continue
        code = code_only(path.read_text())
        for number, line in enumerate(code.splitlines(), 1):
            match = COST_PARAMETERS.search(line)
            if match:
                problems.append(
                    f"{name}:{number}: names {match.group(1)}; scan costs come "
                    f"from lakehouse_read_cost in {SHARED}"
                )
        for call in REQUIRED_CALLS:
            if not re.search(rf"\b{call}\s*\(", code):
                problems.append(f"{name}: does not call {call} ({SHARED})")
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
