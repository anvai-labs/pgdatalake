"""Check that the file paths the lakehouse specs cite exist in the tree.

Reads every Markdown file under specs/lakehouse except the session records
(retro/, handoffs/, HANDOFF-*.md) and the upstream proposals and patches
(upstream/). Of what a reader takes as current text, that is, outside
superseded sections and dated superseded notes, two kinds of citation must
resolve to a tracked file or directory:

* a repository-rooted path (src/..., scripts/..., specs/..., .github/...);
* a relative link, inline or reference-style. Its anchor is not checked.

A citation that names a planned path, a former name, another repository's
tree, or that is not a path, is an exception. EXCEPTIONS lists each with its
reason, and an exception that no longer occurs fails the check, so the list
cannot go stale.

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
# makes it a shell variable's value, as in "$core/Cargo.toml", and a "." or
# "/" before it makes it relative to something else, as in "./src/lib.rs".
TOKEN = re.compile(r"(?<![A-Za-z0-9_./$-])((?:\.github|src|core|scripts|specs|contrib|doc|config)"
                   r"/[A-Za-z0-9_./-]+)")
# A relative link's target: in parentheses, in angle brackets when it has
# spaces, with an optional title; or the definition of a reference-style link.
LINK = re.compile(r"""\]\(\s*(?:<([^>]+)>|([^\s)]+))(?:\s+"[^"]*")?\s*\)""")
DEFINITION = re.compile(r"""^\s{0,3}\[[^\]]+\]:\s*(?:<([^>]+)>|(\S+))(?:\s+"[^"]*")?\s*$""")
# A note is dated: "*(Superseded 2026-12-17: ...)*".
NOTE = re.compile(r"\*\(superseded 20[0-9]{2}-[0-9]{2}-[0-9]{2}", re.IGNORECASE)
# A heading makes its section superseded when it says the word, unless it
# negates it ("Not superseded", "Un-superseded work").
SUPERSEDED = re.compile(r"(?<![\w-])(?<!not )(?<!not yet )superseded\b", re.IGNORECASE)

EXCEPTIONS = [
    (r"src/backend/access/lakehouse/core/target/.*",
     "a build artifact under the Rust workspace, which is never tracked"),
    (r"src/datafusion(?:/.*)?",
     "the reader repository's source tree, not this repository's"),
    (r"config/credentials|config/infra",
     "a deployment's directory, not a repository path"),
    (r"config/loadTable",
     "the REST catalog's `config` and `loadTable` endpoints, not a repository path"),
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
    """Yield (1-based line number, line) of the text a reader takes as current.

    Left out: a section whose heading says it is superseded, and a note, which
    runs from "*(Superseded <date>" to the next ")*" and never past a blank
    line. What follows a note on its line is read. The lines of a fenced code
    block are yielded as they are, since the commands in them cite files, but
    a heading or a note inside one is not recognised.
    """
    section, note, fence = False, False, ""
    for number, line in enumerate(text.split("\n"), 1):
        body = line.lstrip(" ")
        indented = len(line) - len(body) > 3  # four spaces or more make it code
        if fence:
            if body.startswith(fence):
                fence = ""
            yield number, line
            continue
        if body.startswith("```") or body.startswith("~~~"):
            fence, note = body[:3], False
            continue
        if not indented and body.startswith("#"):  # a heading may be indented by three
            section = SUPERSEDED.search(body) is not None
        if section:
            continue
        if not line.strip():
            note = False
        kept = ""
        while line:
            if note:
                end = line.find(")*")
                if end < 0:
                    break  # the note runs on past this line
                line, note = line[end + 2:], False
            else:
                start = NOTE.search(line)
                if start is None:
                    kept, line = kept + line, ""
                else:
                    kept = kept + line[:start.start()] + " "
                    line, note = line[start.end():], True
        yield number, kept


def citations(lines):
    """Yield (line number, kind, citation) for every rooted path and relative link."""
    for number, line in lines:
        for match in TOKEN.finditer(line):
            yield number, "path", match.group(1).rstrip(".,;:").rstrip("/")
        targets = [match.group(1) or match.group(2) for match in LINK.finditer(line)]
        defined = DEFINITION.match(line)
        if defined:
            targets.append(defined.group(1) or defined.group(2))
        for target in targets:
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
