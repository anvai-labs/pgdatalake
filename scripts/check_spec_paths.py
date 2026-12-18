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

Markdown is read through markdown_blocks. A spec cannot be checked (exit 2)
while it holds a line that starts an HTML block other than a comment, a setext
heading, a carriage return, or a heading, fence, comment or HTML block that is
indented or follows a list or block-quote marker: lists and block quotes are
not modelled, so they hold paragraph text only. So is a line of text in which
an HTML comment starts. A link must be written on one line, since lines are
read one at a time. Other inline HTML is not examined.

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
# A definition whose target is on the next line, and the "(" that opens an
# inline link: neither can be read one line at a time when its link runs on.
DEFINITION_OPEN = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:[ \t]*$")
OPEN_LINK = re.compile(r"(?<!\\)\]\(")   # a backslash makes the bracket literal
# A backtick string: one or more backticks, neither preceded nor followed by one.
BACKTICKS = re.compile(r"(?<!`)(`+)(?!`)")
# A bracket, or an escaped character, which is no bracket.
BRACKET = re.compile(r"\\.|[\[\]]")
# A line that starts a list item, and one that starts or continues a block quote.
LIST_ITEM = re.compile(r"^ {0,3}(?:[-+*][ \t]+|[0-9]{1,9}[.)][ \t]+)")
QUOTE = re.compile(r"^ {0,3}>")
SCHEME = re.compile(r"[a-z][a-z0-9+.-]*:", re.IGNORECASE)
# The conventions of RULES §7: a superseded section's heading begins with
# "Superseded" after an optional section number, and a superseded note opens
# with "*(Superseded" and its date on the same line; a backslash before the
# asterisk makes it literal text.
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


def code_spans(blocks):
    """Return {line number: [(start, end), …]}: where each text line lies inside a code span.

    A code span opens with a backtick string and closes with the next backtick
    string of the same length; it may run over the lines of one paragraph. A
    paragraph is a run of text lines with no blank line. It also ends where a
    list item or a block quote starts, since neither continues the paragraph
    before it.
    """
    spans, paragraph, quoted = {}, [], False
    for line in [*blocks, None]:
        if line is None or line.kind != "text" or markdown_blocks.blank(line.text) or (
                LIST_ITEM.match(line.text) or (QUOTE.match(line.text) and not quoted)):
            runs = [(number, found.start(), len(found.group(1)), found.end())
                    for number, item in enumerate(paragraph)
                    for found in BACKTICKS.finditer(item.text)
                    if item.text[found.start() - 1:found.start()] != "\\"]
            opened = 0
            while opened < len(runs):
                closed = next((k for k in range(opened + 1, len(runs))
                               if runs[k][2] == runs[opened][2]), None)
                if closed is None:
                    opened += 1
                    continue
                first, last = runs[opened], runs[closed]
                for k in range(first[0], last[0] + 1):
                    spans.setdefault(paragraph[k].number, []).append(
                        (first[1] if k == first[0] else 0,
                         last[3] if k == last[0] else len(paragraph[k].text)))
                opened = closed + 1
            paragraph, quoted = [], False
        if line is None:
            break
        paragraph.append(line)
        quoted = QUOTE.match(line.text) is not None
    return spans


def in_brackets(text):
    """Whether `text` leaves a "[" open, so that what follows it is link text."""
    depth = 0
    for found in BRACKET.finditer(text):
        depth += (found.group() == "[") - (found.group() == "]")
    return depth > 0


def inside(spans, offset):
    """Whether `offset` lies inside one of the code spans of a line.

    A span that began on an earlier line starts at column 0, so its start counts;
    its end is the column after its closing backtick, so that one does not.
    """
    return any(start <= offset < end for start, end in spans)


def blank_spans(text, spans):
    """The line with its code spans blanked, in place."""
    for start, end in spans:
        text = text[:start] + " " * (end - start) + text[end:]
    return text


def broken_link(text):
    """Why the links of a line cannot be read, or None.

    An inline link whose ")" is not on the line runs on over the next lines,
    as does a reference whose target is on the next line.
    """
    for opened in OPEN_LINK.finditer(text):
        depth, offset = 1, opened.end()
        while depth and offset < len(text):
            if text[offset] == "\\":
                offset += 2
                continue
            depth += (text[offset] == "(") - (text[offset] == ")")
            offset += 1
        if depth:
            return ("opens a link it does not close; write a link's brackets, target and "
                    "title on one line")
    if DEFINITION_OPEN.match(text):
        return "names a reference without its target; write a definition on one line"
    return None


def opens_note(line, offset, spans):
    """Whether the note marker at `offset` of a text line opens a note.

    It does not inside a code span or inside the brackets of a link, whose
    text GitHub shows as it is.
    """
    if inside(spans.get(line.number, ()), offset):
        return False
    return not in_brackets(blank_spans(line.text[:offset], spans.get(line.number, ())))


def prose(text):
    """Yield (1-based line number, text, fenced, code spans) for the text a reader takes
    as current.

    Left out: a superseded section, from its heading to the next heading of the
    same or a higher level; HTML comment blocks; and a superseded note, from
    "*(Superseded <date>" to the next ")*". A note ends at a blank line, a
    heading, a fence or a comment block, whatever its closer. What precedes or
    follows a note on its line is read; the note is blanked where it stands, so
    offsets into the line keep their meaning. A note opens in paragraph text
    only: not in a heading, in indented code, inside a code span or inside
    the brackets of a link. A fenced
    code block's lines are yielded, since the commands in them cite files, but
    they open no section and no note. The spans are the (start, end) offsets of
    the line that lie inside code spans.
    """
    blocks = markdown_blocks.lines(text)
    refused = markdown_blocks.unsupported(blocks)
    if refused is not None:
        raise CannotRun(f"line {refused.number} {markdown_blocks.refusal(refused)}")
    spans = code_spans(blocks)
    section, note, code_chunk = None, False, False
    for position, line in enumerate(blocks):
        previous = blocks[position - 1] if position else None
        indented = line.kind == "text" and line.text.startswith(("\t", "    "))
        code_chunk = indented and (previous is None or previous.kind != "text"
                                   or markdown_blocks.blank(previous.text) or code_chunk)
        if line.kind == "heading":
            note = False
            if section is not None and line.level <= section:
                section = None
            if section is None and SUPERSEDED_HEADING.match(line.heading):
                section = line.level
        elif line.kind == "comment":
            note = False
        if section is not None or line.kind == "comment":
            continue
        if line.kind == "heading":
            yield line.number, line.text, False, ()
            continue
        if line.kind == "fence":
            note = False
            yield line.number, line.text, True, ()
            continue
        if markdown_blocks.blank(line.text):
            note = False
        kept, rest, at = line.text if code_chunk else "", line.text, 0
        while rest and not code_chunk:  # indented code opens no note, and is read whole
            if note:
                end = rest.find(")*")
                if end < 0:
                    break  # the note runs on past this line
                kept, rest, at, note = kept + " " * (end + 2), rest[end + 2:], at + end + 2, False
                continue
            start = next((found for found in NOTE.finditer(rest)
                          if opens_note(line, at + found.start(), spans)), None)
            if start is None:
                kept, rest = kept + rest, ""
            else:
                kept = kept + rest[:start.start()] + " " * (start.end() - start.start())
                at, rest, note = at + start.end(), rest[start.end():], True
        problem = broken_link(blank_spans(kept, spans.get(line.number, ())))
        if problem is not None:
            raise CannotRun(f"line {line.number} {problem}")
        yield line.number, kept, False, spans.get(line.number, ())


def citations(lines):
    """Yield (line number, kind, citation) for every rooted path and relative link."""
    for number, line, fenced, spans in lines:
        for match in TOKEN.finditer(line):
            yield number, "path", match.group(1).rstrip(".").rstrip("/")
        if fenced:
            continue  # code: its brackets are not links
        text = blank_spans(line, spans)
        targets = [match.group(1) or match.group(2) for match in LINK.finditer(text)]
        defined = DEFINITION.match(text)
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
