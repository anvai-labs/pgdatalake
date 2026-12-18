"""Check that the file paths the lakehouse specs cite exist in the tree.

Reads every Markdown file under specs/lakehouse except the session records
(retro/, handoffs/, HANDOFF-*.md) and the upstream proposals and patches
(upstream/). Of what a reader takes as current text, that is, outside
superseded sections and dated superseded notes as RULES §7 defines them, two
kinds of citation must resolve to a tracked file or directory:

* a repository-rooted path (src/..., scripts/..., specs/..., .github/...);
* a relative link, inline or reference-style. Its anchor is not checked.

A citation that names a planned path, a former name, another repository's
tree, or that is not a path, is an exception. EXCEPTIONS lists each with its
reason, and an exception that no longer occurs fails the check, so the list
cannot go stale.

Markdown is read through markdown_blocks: a spec holding raw HTML other than a
whole-line comment, a setext heading or a carriage return cannot be checked
(exit 2). Lists and block quotes are not modelled, so a fence inside one that
GitHub closes at a deeper indentation hides the rest of the file here; RULES
§7 asks for such fences to close within three spaces.

Exit status: 0 every citation resolves, 1 one does not or an exception is
unused, 2 the check could not run.
"""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import unquote

sys.path.insert(0, str(Path(__file__).resolve().parent))
import markdown_blocks  # noqa: E402


SPECS = "specs/lakehouse/"
# Session records describe one moment; the upstream directory holds other
# repositories' patches and proposals.
SKIP = (SPECS + "retro/", SPECS + "handoffs/", SPECS + "upstream/", SPECS + "HANDOFF-")
# A path starts at one of the repository's root directories. A `$` before it
# makes it a shell variable's value, as in "$core/Cargo.toml", and a "." or
# "/" before it makes it relative to something else, as in "./src/lib.rs".
TOKEN = re.compile(r"(?<![A-Za-z0-9_./$-])((?:\.github|\.githooks|src|core|scripts|specs|contrib|doc|config)"
                   r"/[A-Za-z0-9_./-]+)")
# A link title is in double or single quotes or in parentheses.
TITLE = r"""(?:\s+(?:"[^"]*"|'[^']*'|\([^)]*\)))?"""
# A relative link's target, in parentheses or, when it has spaces, angle brackets.
LINK = re.compile(r"\]\(\s*(?:<([^>]+)>|([^\s)]+))" + TITLE + r"\s*\)")
# The definition of a reference-style link; a label starting "^" is a footnote.
DEFINITION = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:\s*(?:<([^>]+)>|(\S+))" + TITLE + r"\s*$")
CODE_SPAN = re.compile(r"(`+)(?:(?!\1).)+?\1")
SCHEME = re.compile(r"[a-z][a-z0-9+.-]*:", re.IGNORECASE)
# The conventions of RULES §7: a superseded section's heading begins with
# "Superseded" after an optional section number, and a superseded note opens
# with "*(Superseded" and its date on the same line.
SUPERSEDED_HEADING = re.compile(r"(?:[0-9]+(?:\.[0-9]+)*\.?\s+)?Superseded\b")
NOTE = re.compile(r"\*\(Superseded [0-9]{4}-[0-9]{2}-[0-9]{2}")

EXCEPTIONS = [
    (r"src/backend/access/lakehouse/core/target/.*",
     "a build artifact under the Rust workspace, which is never tracked"),
    (r"src/datafusion(?:/.*)?",
     "the reader repository's source tree, not this repository's"),
    (r"config/credentials",
     "AWS's shared config/credentials profile files, not a repository path"),
    (r"config/infra",
     "a configuration and infrastructure revision, not a repository path"),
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
    """Yield (1-based line number, line, fenced) for the text a reader takes as current.

    Left out: a superseded section, from its heading to the next heading of the
    same or a higher level; HTML comment blocks; and a superseded note, from
    "*(Superseded <date>" to the next ")*". A note ends at a blank line, a
    heading or a fence, whatever its closer. What precedes or follows a note
    on its line is read. A fenced code block's lines are yielded, since the
    commands in them cite files, but they open no section and no note.
    """
    section, note = None, False
    blocks = markdown_blocks.lines(text)
    refused = markdown_blocks.unsupported(blocks)
    if refused is not None:
        raise CannotRun(f"line {refused.number} holds {markdown_blocks.REFUSAL}; "
                        "write Markdown with ATX headings and LF line endings")
    for line in blocks:
        if line.kind == "heading":
            note = False
            if section is not None and line.level <= section:
                section = None
            if section is None and SUPERSEDED_HEADING.match(line.heading):
                section = line.level
        if line.kind == "comment":
            note = False
        if section is not None or line.kind == "comment":
            continue
        if line.kind == "fence":
            note = False
            yield line.number, line.text, True
            continue
        if markdown_blocks.blank(line.text):
            note = False
        rest, kept = line.text, ""
        while rest:
            if note:
                end = rest.find(")*")
                if end < 0:
                    break  # the note runs on past this line
                rest, note = rest[end + 2:], False
            else:
                start = next((match for match in NOTE.finditer(rest)
                              if not in_code_span(rest, match.start())), None)
                if start is None:
                    kept, rest = kept + rest, ""
                else:
                    kept = kept + rest[:start.start()] + " "
                    rest, note = rest[start.end():], True
        yield line.number, kept, False


def in_code_span(text, offset):
    """Whether `offset` falls inside a code span of `text`."""
    return any(span.start() < offset < span.end() for span in CODE_SPAN.finditer(text))


def citations(lines):
    """Yield (line number, kind, citation) for every rooted path and relative link."""
    for number, line, fenced in lines:
        for match in TOKEN.finditer(line):
            yield number, "path", match.group(1).rstrip(".").rstrip("/")
        if fenced:
            continue  # code: its brackets are not links
        outside_code = CODE_SPAN.sub(" ", line)
        targets = [match.group(1) or match.group(2) for match in LINK.finditer(outside_code)]
        defined = DEFINITION.match(outside_code)
        if defined:
            targets.append(defined.group(1) or defined.group(2))
        for target in targets:
            if SCHEME.match(target):
                continue  # another site
            path = unquote(target.split("#")[0].split("?")[0])  # "#…" alone: this page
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
        try:
            text = (root / spec).read_bytes().decode("utf-8")
        except (OSError, UnicodeDecodeError) as error:
            raise CannotRun(f"{spec} cannot be read as UTF-8 text: {error}") from None
        try:
            lines = list(prose(text))
        except CannotRun as error:
            raise CannotRun(f"{spec}: {error}") from None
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
