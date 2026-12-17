"""Check that the file paths the lakehouse specs cite exist in the tree.

Reads every Markdown file under specs/lakehouse except the session records
(retro/, handoffs/, HANDOFF-*.md) and the upstream proposals and patches
(upstream/). Outside text marked superseded, two kinds of citation must
resolve to a tracked file or directory:

* a repository-rooted path (src/..., scripts/..., specs/..., .github/...);
* a relative Markdown link. Its anchor is not checked.

A citation that names something outside the repository, or that is not a
path, is an exception. EXCEPTIONS lists each with its reason, and an exception
that no longer occurs fails the check, so the list cannot go stale.

Exit status: 0 every citation resolves, 1 one does not or an exception is
unused, 2 the check could not run.
"""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys


SPECS = "specs/lakehouse/"
# Session records describe one moment; the upstream directory holds other
# repositories' patches and proposals.
SKIP = (SPECS + "retro/", SPECS + "handoffs/", SPECS + "upstream/", SPECS + "HANDOFF-")
# A path starts at one of the repository's root directories. A `$` before it
# makes it a shell variable's value, as in "$core/Cargo.toml".
TOKEN = re.compile(r"(?<![A-Za-z0-9_./$-])((?:\.github|src|core|scripts|specs|contrib|doc|config)"
                   r"/[A-Za-z0-9_./-]+)")
LINK = re.compile(r"\]\(([^)\s]+)\)")
MARK = "*(Superseded"

EXCEPTIONS = [
    (r".*/target/.*",
     "a build artifact, which is never tracked"),
    (r"src/datafusion(?:/.*)?|src/lib\.rs",
     "the reader repository's source tree, not this repository's"),
    (r"config/credentials|config/infra",
     "a deployment's directory, not a repository path"),
    (r"config/loadTable",
     "a Trino property name, not a repository path"),
    (r"specs/iceberg",
     "the specifications' former name, in the dated status list"),
    (r"specs/lakehouse/retro/mN\.md",
     "a placeholder for the retrospective of any milestone"),
    (r"src/test/isolation/lakehouse",
     "the isolation suite that 10-testing section 3 requires and the tree does not have"),
]


class CannotRun(Exception):
    """The check itself cannot run; exit 2."""


def git(root, *args):
    result = subprocess.run(["git", "-C", str(root), *args], capture_output=True)
    if result.returncode:
        detail = result.stderr.decode("utf-8", "replace").strip().splitlines()
        raise CannotRun(f"git {args[0]} failed: {detail[-1] if detail else result.returncode}")
    return result.stdout


def tracked(root):
    """Return the tracked files and, from them, every directory."""
    names = git(root, "ls-files", "-z").split(b"\0")
    files = {name.decode("utf-8", "surrogateescape") for name in names if name}
    directories = {"/".join(path.split("/")[:cut]) for path in files
                   for cut in range(1, len(path.split("/")))}
    return files, directories


def prose(text):
    """Yield (1-based line number, line) outside superseded sections and notes.

    A section is superseded when its heading says so. A note runs from
    "*(Superseded" to the next ")*", across lines; what follows it on a line
    is still read.
    """
    section, note = False, False
    for number, line in enumerate(text.split("\n"), 1):
        if line.startswith("#"):
            section = "superseded" in line.lower()
        if section:
            continue
        kept = ""
        while line:
            if note:
                end = line.find(")*")
                if end < 0:
                    break  # the note runs on past this line
                line, note = line[end + 2:], False
            else:
                start = line.find(MARK)
                if start < 0:
                    kept, line = kept + line, ""
                else:
                    kept, line, note = kept + line[:start] + " ", line[start + len(MARK):], True
        yield number, kept


def citations(lines):
    """Yield (line number, kind, citation) for every rooted path and relative link."""
    for number, line in lines:
        for match in TOKEN.finditer(line):
            yield number, "path", match.group(1).rstrip(".,;:").rstrip("/")
        for match in LINK.finditer(line):
            target = match.group(1)
            if re.match(r"[a-z][a-z0-9+.-]*:", target) or target.startswith("#"):
                continue  # another site, or this page
            path = target.split("#")[0]
            if path:
                yield number, "link", path


def exception_for(citation):
    for pattern, reason in EXCEPTIONS:
        if re.fullmatch(pattern, citation):
            return pattern, reason
    return None


def check(root):
    """Return (citation count, problems, used exception patterns)."""
    files, directories = tracked(root)
    specs = sorted(path for path in files if path.startswith(SPECS) and path.endswith(".md")
                   and not path.startswith(SKIP))
    if not specs:
        raise CannotRun(f"no spec files under {SPECS}")
    problems, used, count = [], set(), 0
    for spec in specs:
        lines = prose((root / spec).read_text(encoding="utf-8"))
        for number, kind, citation in citations(lines):
            count += 1
            if kind == "link":
                resolved = os.path.normpath(os.path.join(os.path.dirname(spec), citation))
                if resolved not in files and resolved not in directories:
                    problems.append(f"{spec}:{number}: link to {citation}, "
                                     "which is not in the tree")
            elif citation not in files and citation not in directories:
                matched = exception_for(citation)
                if matched:
                    used.add(matched[0])
                else:
                    problems.append(f"{spec}:{number}: {citation}, which is not in the tree")
    for pattern, reason in EXCEPTIONS:
        if pattern not in used:
            problems.append(f"exception no longer used, remove it: {pattern} ({reason})")
    return count, problems, used


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent,
                        help="repository whose specs are checked")
    args = parser.parse_args()
    try:
        count, problems, used = check(args.root)
    except CannotRun as error:
        print(f"spec paths: {error}", file=sys.stderr)
        return 2
    if problems:
        print("spec paths: citations that do not resolve, or exceptions without a citation:",
              file=sys.stderr)
        for problem in problems:
            print(f"  {problem}", file=sys.stderr)
        return 1
    print(f"spec paths: {count} citations resolve ({len(used)} exceptions in use)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
