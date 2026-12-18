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

Markdown is read through markdown_blocks, and a paragraph is found as
CommonMark has it, so that a code span, a link's brackets and a superseded
note are read where GitHub shows them. A spec cannot be checked (exit 2)
while it holds a line that markdown_blocks refuses: one that starts an HTML
block other than a comment, a setext heading, a carriage return, or a heading,
fence, comment, HTML block or block quote that is indented, follows a list
marker, or lies inside a list or a block quote. Lists and block quotes are
not modelled: they hold paragraph text only. So is a line of text in which an
HTML comment starts, a link that runs over two lines, and a line whose
reading would depend on the indentation of a list item this check does not
track: the message names it. Other inline HTML is not examined.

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
# A link target: in angle brackets, or a run without whitespace, angle brackets
# or bare parentheses, in which a backslash escapes and one pair of balanced
# parentheses is allowed.
TARGET = r"""(?:<([^<>\x00-\x1f]*)>|((?:[^\s()<>\\\x00-\x1f\x7f]|\\.|\([^\s()\\]*\))+))"""
# A relative link's target, after "](".
LINK = re.compile(r"\]\(\s*" + TARGET + TITLE + r"\s*\)")
# The definition of a reference-style link; a label starting "^" is a footnote.
DEFINITION = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:\s*" + TARGET + TITLE + r"\s*$")
# A definition whose target is on the next line, and the "(" that opens an
# inline link: neither can be read one line at a time when its link runs on.
DEFINITION_OPEN = re.compile(r"^ {0,3}\[(?!\^)[^\]]+\]:[ \t]*$")
OPEN_LINK = re.compile(r"(?<!\\)\]\(")   # a backslash makes the bracket literal
# A backtick string: one or more backticks, neither preceded nor followed by one.
BACKTICKS = re.compile(r"(?<!`)(`+)(?!`)")
# A bracket, or an escaped character, which is no bracket.
BRACKET = re.compile(r"\\.|[\[\]]")
# An escaped character and an unescaped pipe, which separates a table's cells.
PIPE = re.compile(r"\\.|\|")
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


def cells_in(row):
    """The number of cells in a table row: one more than its unescaped pipes."""
    text = "".join(found.group() for found in PIPE.finditer(row) if found.group() == "|")
    pipes = len(text) - (1 if row.lstrip().startswith("|") else 0) - (1 if row.rstrip().endswith("|") else 0)
    return max(pipes, 0) + 1


def content_of(text):
    """What a line holds past its block-quote markers, or None when that is code."""
    markers = markdown_blocks.quote_markers(text)
    return (markdown_blocks.after_quotes(text) if markers else markdown_blocks.unindented(text))


def indentation(text):
    """The width of the spaces and tabs a line begins with."""
    return markdown_blocks.columns(text)


# The start of a list item's first line: its indentation, its marker and the
# spaces that follow, which give the indentation of the item's content.
ITEM_START = re.compile(r"^( {0,3})((?:[-+*]|[0-9]{1,9}[.)]))([ \t]+)")
# A line indented one to three spaces.
INDENTED = re.compile(r"^ {1,3}[^ ]")


def item_of(text):
    """Return what a line gives when it is a list item's first line, else None: the indentation
    of the innermost item's content, and the rest of the line past the last marker.

    Markers on one line nest: "- - x" begins an item inside an item. With five
    or more spaces after a marker the rest of the line is code, and the item's
    content is indented by one space past the marker.
    """
    rest, depth = text, 0
    while True:
        found = ITEM_START.match(rest)
        if not found:
            break
        spaces = found.group(3)
        depth += len(found.group(1)) + len(found.group(2)) + (1 if len(spaces) - 1 >= 4 else len(spaces))
        rest = rest[found.end():]
    return (depth, rest) if depth else None


def table_starts(header, delimiter):
    """Whether two lines' contents begin a table: a header row, then a delimiter row
    of at least two cells, with as many cells as the header."""
    return (header is not None and delimiter is not None
            and markdown_blocks.delimiter_row(delimiter) and not markdown_blocks.blank(header)
            and cells_in(header) == cells_in(delimiter) > 1)


def within(text, item):
    """The line as it stands in a list item whose content is indented `item` spaces, when the
    line lies in it; else the line itself."""
    return text[item:] if item is not None and indentation(text) >= item else text


def cannot_tell(what):
    return (f"line {{number}}: {what}, where this check cannot tell whether it continues the "
            "paragraph; write it at column 0, or leave a blank line before it")


OWN = "own"   # the line is a block of its own; the next line starts a new paragraph


def lazy_indented(blocks, index, shift, unsure, quoted=False):
    """How to read a lazy line indented four columns or more.

    The line lies outside the list item or the quotes its paragraph lies in,
    and CommonMark measures its indentation from there, past the `shift`
    columns the container would take: plain text continues the paragraph, and
    under a list item the start of a block ends it and stands alone. Under a
    block quote the answer depends on how deeply the quote is nested, so such
    a line is refused. Where the container's indentation is not known, an
    indented line is refused as well.
    """
    text = blocks[index].text
    if not shift:
        if unsure:
            raise CannotRun(cannot_tell("a line indented four spaces or more follows a paragraph line")
                            .format(number=blocks[index].number))
        return False                      # plain text, indented: it continues the paragraph
    rest = markdown_blocks.unindented(text[min(indentation(text), shift):])
    if rest is not None and (markdown_blocks.starts(rest) or markdown_blocks.list_item(rest)
                             or markdown_blocks.thematic(rest) or markdown_blocks.bare_marker(rest)):
        if quoted:
            raise CannotRun(cannot_tell("a line indented four spaces or more that begins a block "
                                        "follows a paragraph line under a block quote")
                            .format(number=blocks[index].number))
        return OWN                        # a block begins outside the item, and stands alone
    return False


def begins_block(blocks, index, state):
    """Whether the text line at `index` begins a block, and with it a paragraph.

    `state` describes the paragraph so far: the number of block-quote markers
    it lies under, the content indentation of the list item it lies in (None
    when it lies in none), whether it may lie in a list item whose
    indentation is not known, and the width of its first line's block-quote
    prefix. A line begins a block inside its list item and under its quote
    markers, where the line is read; on a lazy line, which lies outside them,
    every list item begins a block. Where the answer would depend on an
    indentation that is not known, the line is refused.
    """
    text = blocks[index].text
    quoted, item, unsure = state[:3]
    markers = markdown_blocks.quote_markers(text)
    if item is None:
        line, lazy = text, bool(quoted) and not markers
        if markers > quoted:
            return True                       # a block quote begins, or a nested one
        if lazy and indentation(text) >= 4:
            return lazy_indented(blocks, index, state[3], unsure, quoted=True)
    elif markers:
        return True                           # a block quote begins outside the item
    else:
        lazy = indentation(text) < item       # outside the item: a lazy line for it
        line = within(text, item)
    content = content_of(line)
    if content is not None and markdown_blocks.starts(content) in ("heading", "fence", "comment",
                                                                   "html"):
        return OWN                        # a heading, fence or comment inside the item
    if content is None and lazy:
        return lazy_indented(blocks, index, item, False)
    if content is None:                   # indented four inside the item: it continues the paragraph
        if unsure:
            raise CannotRun(cannot_tell("a line indented four spaces or more follows a paragraph line")
                            .format(number=blocks[index].number))
        return False
    if not content or markdown_blocks.bare_marker(content):
        return OWN                        # a line that holds only a marker
    if markdown_blocks.thematic(content):
        return OWN                        # a thematic break
    if not markdown_blocks.list_item(content):
        return False
    if lazy:
        return True                       # on a lazy line every list item begins a block
    if markdown_blocks.interrupting_item(content):
        return True                       # a bullet, or an ordered item numbered 1
    if item is None and unsure:
        raise CannotRun(cannot_tell("an ordered list item with a number other than 1 follows a "
                                    "paragraph line").format(number=blocks[index].number))
    return False                          # at top level, inside a block quote or inside the item


def opens_comment(blocks, index, state):
    """Whether the text line at `index` opens an HTML comment inside its list item that does
    not close on the same line."""
    text = blocks[index].text
    item = state[1]
    line = within(text, item) if item is not None else text
    content = content_of(line)
    return (content is not None and markdown_blocks.starts(content) == "comment"
            and "-->" not in content)


def table_ends(blocks, index, state, paragraph):
    """Whether the text line at `index` is the delimiter row of a table whose header row is the
    line before it, in the paragraph so far. Raises CannotRun inside a list item whose
    indentation is not known."""
    quoted, item, unsure = state[:3]
    header, delimiter = blocks[index - 1].text, blocks[index].text
    own = item_of(header) if item is not None else None
    header = own[1] if own else within(header, item)
    delimiter = within(delimiter, item)
    if not table_starts(content_of(header), content_of(delimiter)):
        return False
    if any(markdown_blocks.quote_markers(line) != quoted for line in (blocks[index - 1].text,
                                                                     blocks[index].text)):
        return False                      # a lazy line forms no table
    if item is None:
        if unsure and len(paragraph) > 1:
            raise CannotRun(cannot_tell("a table's header row follows a paragraph line")
                            .format(number=blocks[index].number))
        return True
    # Inside a list item the table begins where both rows lie at the item's indentation,
    # or the header row is the item's own first line.
    return bool(own) or indentation(blocks[index - 1].text) >= item


def leaves_table(text, item=None):
    """Whether a line ends the table before it: it lies outside the list item the table is
    in, is code, or begins another block, each read inside that item."""
    if item is not None and indentation(text) < item:
        return True                        # outside the item the table lies in
    content = markdown_blocks.unindented(within(text, item)) if item is not None \
        else markdown_blocks.unindented(text)
    if content is None:
        return True                        # code, which the caller reads as standing alone
    # A plain line after the rows is one more row, a link reference definition included.
    return (content is None or bool(markdown_blocks.quote_markers(text))
            or markdown_blocks.list_item(content) or markdown_blocks.thematic(content)
            or markdown_blocks.bare_marker(content) or markdown_blocks.starts(content) is not None
            or "<!--" in content)


def place(text, state, after_code):
    """Return the state for a paragraph whose first line is `text`, given the block before it.

    The list item the line lies in is the one the block before it lay in, or
    one the line begins itself, measured from that item's content. A line
    indented one to three columns in it may lie in an item whose indentation
    is not known, as may one that follows a line of code. The block-quote
    markers are the line's own, with the width of their prefix.
    """
    quoted = markdown_blocks.quote_markers(text)
    item = state[1]
    inside = item is not None and indentation(text) >= item
    if not inside:
        item = None                       # the paragraph begins outside that item
    first = item_of(within(text, item)) if item is not None else item_of(text)
    if first is not None:
        return quoted, (item or 0) + first[0], False, len(markdown_blocks.quote_prefix(text))
    unsure = item is None and (bool(INDENTED.match(text)) or after_code)
    return quoted, item, unsure, len(markdown_blocks.quote_prefix(text))


def still_open(open_item, text):
    """The list item a line that stands alone leaves open: the one it begins, the one it
    lies in, or none."""
    first = item_of(text)
    if first is not None:
        return first[0]
    return open_item if open_item is not None and indentation(text) >= open_item else None


def paragraphs(blocks):
    """Return the text Lines of each paragraph, in order, and the lines of comments
    inside list items, which no reader sees.

    A paragraph is a run of text lines with no blank line. It also ends where
    a block begins, as CommonMark has it: a list item that can interrupt a
    paragraph (a bullet, or an ordered item numbered 1), a thematic break, a
    block quote with a deeper marker than the paragraph lies under, a table,
    whose rows are each a paragraph of their own until a blank line or a line
    that begins another block, or a line that holds only a marker. An ordered
    item with another number and an indented line do not end one at top level
    or inside a block quote. On a lazy line, which lies outside the list item
    or the quotes the paragraph lies in, every list item begins a block, and
    plain text continues the paragraph while the start of a block ends it. A
    line with fewer quote markers continues a quoted paragraph lazily. A line
    that is code stands alone: indented four columns past the list item it
    lies in, or four past a quote marker, each where no paragraph is open,
    since an open paragraph takes an indented line as its text. An open
    comment inside a list item is not read. The list item a line lies in is
    known from the lines before it, across blank lines and lines of code, and
    ends at a line outside it. Where it is not known, the shapes that would
    depend on it are refused.
    """
    open_item = None                      # the list item the next line may lie in
    hidden, found = set(), []            # comments inside items, and the paragraphs
    paragraph, state, table, after_code, comment = [], None, False, False, False
    for position in range(len(blocks) + 1):
        line = blocks[position] if position < len(blocks) else None
        text = line.text if line is not None else ""
        fresh = (0, open_item, False, 0)
        held = state if state is not None else fresh
        markers = markdown_blocks.quote_markers(text)
        lazy = (bool(held[0]) and not markers) if held[1] is None else indentation(text) < held[1]
        # The width of the block-quote markers a line leaves out before a quoted paragraph.
        # Indented four past a marker is code where no paragraph is open, or where the line
        # begins a new block: a deeper quote, or a list item outside the one it follows. An
        # open paragraph takes any other indented line as its text.
        new_block = (not paragraph or markers > held[0] or item_of(text) is not None and (
            lazy or markdown_blocks.interrupting_item(text)))
        past = markdown_blocks.code_after_marker(text) if new_block else False
        # A line outside the open item ends that item: its indentation counts from column 0.
        held_by = open_item if open_item is not None and indentation(text) >= open_item else None
        indented = indentation(text) - (held_by or 0)
        code = line is not None and line.kind == "text" and (
            past or indented >= 4 and not paragraph)
        if line is None or line.kind != "text" or markdown_blocks.blank(text) or code:
            if paragraph:
                found.append(paragraph)
            paragraph, state, table, comment = [], None, False, False
            after_code = bool(code) and not past
            if line is None:
                return found, hidden
            if line.kind != "text":
                open_item = None           # a block at column 0 ends any list
            elif not markdown_blocks.blank(text):
                open_item = still_open(open_item, text)
            continue                        # a blank line, another block, or a line of code
        if comment:
            comment = "-->" not in text     # the rest of a comment inside an item is not read
            open_item = still_open(open_item, text)
            hidden.add(line.number)
            continue
        if table and not leaves_table(text, open_item):
            found.append([line])                    # the delimiter row, and each row after it, stands alone
            open_item = still_open(open_item, text)
            continue
        table = False
        if paragraph and table_ends(blocks, position, state, paragraph):
            header = paragraph.pop()       # the table's header row is a paragraph of its own
            if paragraph:
                found.append(paragraph)
            found.append([header])
            paragraph, state, table = [], None, True
            open_item = still_open(open_item, text)
            found.append([line])
            continue
        begins = begins_block(blocks, position, state or fresh)
        if begins:
            if paragraph:
                found.append(paragraph)
            paragraph = []
            state = place(text, state or fresh, False) if begins == OWN else (state or fresh)
            if begins == OWN:
                open_item = state[1]
                comment = opens_comment(blocks, position, state)
                if comment:
                    hidden.add(line.number)
        if not begins and not paragraph and DEFINITION.match(text):
            open_item = still_open(open_item, text)
            after_code = False
            continue                        # a link reference definition, which GitHub does not show
        if begins == OWN:
            after_code = False
            continue                        # a heading, a fence, a comment or a break holds no text
        if not paragraph:
            state = place(text, state or fresh, after_code)
        paragraph.append(line)
        after_code = False
        open_item = state[1]


def bracket_depth(text):
    """The number of "[" that `text` leaves unclosed: what follows may be link text."""
    depth = 0
    for found in BRACKET.finditer(text):
        depth += (found.group() == "[") - (found.group() == "]")
    return depth


def inline(blocks):
    """Return (spans, opened, starts, hidden) for the text lines of a Markdown text.

    spans maps a line number to the (start, end) offsets of the line that lie
    inside code spans. A code span opens with a backtick string and closes
    with the next backtick string of the same length, over the lines of one
    paragraph. opened maps a line number to the number of "[" that its
    paragraph's earlier lines leave unclosed before it: what follows is link
    text. starts holds the number of every line that begins a paragraph, or
    stands alone: nothing before it continues into it. hidden holds the number
    of every line of a comment inside a list item, which no reader sees.
    """
    spans, opened, starts, hidden = {}, {}, set(), set()
    paragraphs_, hidden = paragraphs(blocks)
    for paragraph in paragraphs_:
        starts.add(paragraph[0].number)
        runs = [(number, found.start(), len(found.group(1)), found.end())
                for number, item in enumerate(paragraph)
                for found in BACKTICKS.finditer(item.text)
                if item.text[found.start() - 1:found.start()] != "\\"]
        pending = 0
        while pending < len(runs):
            closed = next((k for k in range(pending + 1, len(runs))
                           if runs[k][2] == runs[pending][2]), None)
            if closed is None:
                pending += 1
                continue
            first, last = runs[pending], runs[closed]
            for k in range(first[0], last[0] + 1):
                spans.setdefault(paragraph[k].number, []).append(
                    (first[1] if k == first[0] else 0,
                     last[3] if k == last[0] else len(paragraph[k].text)))
            pending = closed + 1
        depth = 0
        for item in paragraph:
            opened[item.number] = depth
            depth += bracket_depth(blank_spans(item.text, spans.get(item.number, ())))
    # A line in no paragraph stands alone: nothing before it continues into it.
    in_paragraph = set(opened)
    starts.update(line.number for line in blocks if line.kind == "text" and line.number not in in_paragraph)
    return spans, opened, starts, hidden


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


def opens_note(line, offset, spans, opened):
    """Whether the note marker at `offset` of a text line opens a note.

    It does not inside a code span or inside the brackets of a link, whose
    text GitHub shows as it is. The brackets may have opened on an earlier
    line of the same paragraph.
    """
    if inside(spans.get(line.number, ()), offset):
        return False
    prefix = blank_spans(line.text[:offset], spans.get(line.number, ()))
    return opened.get(line.number, 0) + bracket_depth(prefix) <= 0


def prose(text):
    """Yield (1-based line number, text, fenced, code spans) for the text a reader takes
    as current.

    Left out: a superseded section, from its heading to the next heading of the
    same or a higher level; HTML comment blocks; and a superseded note, from
    "*(Superseded <date>" to the next ")*". A note ends with its paragraph:
    at a blank line, a heading, a fence, a comment block or the start of any
    other block, whatever its closer. What precedes or follows a note on its
    line is read; the note is blanked where it stands, so offsets into the
    line keep their meaning. A note opens in paragraph text only: not in a
    heading, in code, inside a code span or inside the brackets of a link.
    Code is a text line in no paragraph: indented four columns past the list
    item it lies in, or four past a quote marker. A fenced code block's lines
    are yielded, since the commands in them cite files, but they open no
    section and no note. The spans are the (start, end) offsets of the line
    that lie inside code spans.
    """
    blocks = markdown_blocks.lines(text)
    refused = markdown_blocks.unsupported(blocks)
    if refused is not None:
        raise CannotRun(f"line {refused.number} {markdown_blocks.refusal(refused)}")
    spans, opened, starts, hidden = inline(blocks)
    section, note = None, False
    for position, line in enumerate(blocks):
        # A text line in no paragraph stands alone, as code or a block of its own: it is
        # read whole, and no note opens in it.
        alone = line.kind == "text" and line.number not in opened
        if line.number in hidden:
            continue                        # a comment inside a list item
        # A note lasts no longer than its paragraph: it ends at a blank line and at the
        # start of a paragraph or of a block. The other kinds of line never reach a note.
        if line.number in starts:
            note = False
        if line.kind == "heading":
            if section is not None and line.level <= section:
                section = None
            if section is None and SUPERSEDED_HEADING.match(line.heading):
                section = line.level
        if section is not None or line.kind == "comment":
            continue
        if line.kind == "heading":
            yield line.number, line.text, False, ()
            continue
        if line.kind == "fence":
            yield line.number, line.text, True, ()
            continue
        kept, rest, at = line.text if alone else "", line.text, 0
        while rest and not alone:
            if note:
                end = rest.find(")*")
                if end < 0:
                    break  # the note runs on past this line
                kept, rest, at, note = kept + " " * (end + 2), rest[end + 2:], at + end + 2, False
                continue
            start = next((found for found in NOTE.finditer(rest)
                          if opens_note(line, at + found.start(), spans, opened)), None)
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
