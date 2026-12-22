"""Check that the file paths the lakehouse specs cite exist in the tree.

Reads every Markdown file under specs/lakehouse except the session records
(retro/, handoffs/, HANDOFF-*.md) and the upstream proposals and patches
(upstream/). Outside text marked superseded, two kinds of citation must
resolve to a tracked file or directory:

* a repository-rooted path (src/..., scripts/..., specs/..., .github/...);
* a relative link's target. Its anchor is not checked.

The check does not work out which links GitHub shows. A Markdown link or
definition has its target right after "](" or "]:", so the target after each
of them is checked, in a code span or a comment too: a superset of the live
links, which no rule about paragraphs, lists or code spans can shrink. A
target that is not plain, and an HTML href or src attribute, is refused. Only
fenced code is left out, and only for links.

What is superseded is defined on the source text (RULES section 7): a section
under a "Superseded" heading, and a note from "*(Superseded <date>" to ")*". A
definition holds for the whole document, so its target is checked there too.

A citation that names a planned path, a former name, another repository's
tree, or that is not a path, is an exception. EXCEPTIONS lists each with its
reason, and an exception that no longer occurs fails the check, so the list
cannot go stale.

Headings and fences are read by markdown_blocks, whose refusals apply.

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
# What stands before the target of every Markdown link, image and definition.
OPENER = re.compile(r"\](?:\(|:)")
# A plain target and at most a title in double quotes, up to the end of the link or, for a
# definition, of the line.
PLAIN = r" *([A-Za-z0-9#./][A-Za-z0-9#./_%?=&~:+,@-]*)(?: +\"[^\"\\]*\")? *"
TARGET = {"](": re.compile(PLAIN + r"\)"), "]:": re.compile(PLAIN + r"$")}
HTML_LINK = re.compile(r"\b(?:href|src|srcset)[ \t]*(?:=|$)", re.IGNORECASE)
OTHER_SITE = re.compile(r"https?://|mailto:", re.IGNORECASE)
# Whitespace other than a space or a tab, a control character and a byte order mark, which
# Markdown, HTML and Python do not read alike.
UNUSUAL = re.compile(r"[^\S \t]|[\x00-\x08\x0e-\x1f\x7f\ufeff]")
# Markdown has three kinds of heading: "#", an underline of "-" or "=", and HTML. In a
# superseded section, a line that may be one where markdown_blocks reads text is refused.
MARKERS = r"[ \t]*(?:(?:>|[-+*]|[0-9]{1,9}[.)])[ \t]+|>)*"
MAY_BE_HEADING = re.compile(MARKERS + r"#{1,6}(?:[ \t]|$)|.*<h[1-6]", re.IGNORECASE)
UNDERLINE = re.compile(r"[ \t>]*(?:-+|=+)[ \t]*$")
# The line on which a note opens may be code: four columns stand before or among its markers.
MAY_BE_CODE = re.compile(r"[ \t>*+.)0-9-]*(?: {4}|\t)")
# How each further line of a note starts, whatever its indentation: as no Markdown block does
# (a heading, fence, HTML, comment, list item, quote, break, table, underline or footnote). So
# it continues the paragraph the note is in.
CONTINUES = re.compile(r"[ \t]*(?:[^\W\d_]|[0-9](?![0-9]*[.)](?:[ \t]|$))|`(?!``)|[*_]{1,2}[^\W_]"
                       r"|\[(?!.*\]:)|[]()\"'/.,;$@&%\u00a7\u2013\u2014\u2018-\u201d\u2026\u2192])")
# The conventions of RULES section 7: a superseded section's heading begins with
# "Superseded" after an optional section number, and a superseded note opens
# with "*(Superseded" and its date on the same line, unless a backslash escapes it.
SUPERSEDED_HEADING = re.compile(r"(?:[0-9]+(?:\.[0-9]+)*\.?\s+)?Superseded\b")
NOTE = re.compile(r"(?<!\\)\*\(Superseded [0-9]{4}-[0-9]{2}-[0-9]{2}")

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


def without_notes(blocks):
    """Yield (line, its text with each superseded note blanked). A note is refused when it does
    not close before a line that may not continue its paragraph."""
    opened = None                          # the line on which the note being read opened
    for line in blocks:
        text, at = line.text, 0
        if opened and not CONTINUES.match(text):
            break
        while line.kind == "text":
            if not opened:
                note = NOTE.search(text, at)
                if note is None:
                    break
                if MAY_BE_CODE.match(line.text):
                    raise CannotRun(f"line {line.number}: a superseded note opens after four columns "
                                    "of indentation, which may be code; indent the note less")
                opened, at = line.number, note.start()
            end = text.find(")*", at)
            stop = len(text) if end < 0 else end + 2
            text = text[:at] + " " * (stop - at) + text[stop:]
            if end < 0:
                break
            opened, at = None, stop
        yield line, text
    if opened:
        raise CannotRun(f"line {opened}: a superseded note does not close; end it with )* before "
                        "a blank line, and start each of its lines with a word")


def link_targets(line, text, openers):
    """Yield the relative path after each of `openers` on a line; refuse a target it cannot read."""
    for found in OPENER.finditer(text):
        if found.group() not in openers:
            continue
        target = TARGET[found.group()].match(text, found.end())
        if target is None:
            raise CannotRun(f'line {line.number}: no plain target after "{found.group()}"; write a link as '
                            '[text](target) or [text](target "title") and a definition as [label]: target, '
                            "on one line, and code that holds these characters in a fence")
        if not OTHER_SITE.match(target.group(1)):
            path = unquote(target.group(1).split("#")[0].split("?")[0])  # "#..." alone: this page
            if path:
                yield path


def citations(text):
    """Yield (line number, kind, citation) for each rooted path and relative link to check."""
    blocks = markdown_blocks.lines(text)
    refused = markdown_blocks.unsupported(blocks)
    if refused is not None:
        raise CannotRun(f"line {refused.number}: {markdown_blocks.refusal(refused)}")
    for line in blocks:
        if UNUSUAL.search(line.text):
            raise CannotRun(f"line {line.number}: holds whitespace other than a space or a tab, a "
                            "control character or a byte order mark; write a plain space")
    section = None                         # the level of the superseded section being read
    above = ""                             # the text line above, without quote markers
    for line, current in without_notes(blocks):
        if line.kind == "heading":
            if section is not None and line.level <= section:
                section = None
            if section is None and SUPERSEDED_HEADING.match(line.heading):
                section = line.level
        elif section is not None and line.kind == "text" and (
                MAY_BE_HEADING.match(line.text) or above and UNDERLINE.match(line.text)):
            raise CannotRun(f"line {line.number}: may be a heading, which would end the superseded "
                            "section; write a heading as # at column 0, and a blank line above a break")
        above = line.text.strip(" \t>") if line.kind == "text" else ""
        if section is None:
            for match in TOKEN.finditer(current):
                yield line.number, "path", match.group(1).rstrip(".").rstrip("/")
        if line.kind == "fence":
            continue                       # code: its brackets are not links
        # A definition holds for the whole document, in superseded text too.
        for path in link_targets(line, line.text, ("]:",)):
            yield line.number, "link", path
        if section is None:
            for path in link_targets(line, current, ("](",)):
                yield line.number, "link", path
            if HTML_LINK.search(current):
                raise CannotRun(f"line {line.number}: an HTML href or src; write a Markdown link")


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
            cited = list(citations(text))
        except CannotRun as error:
            raise CannotRun(f"{spec}: {error}") from None
        for number, kind, citation in cited:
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
