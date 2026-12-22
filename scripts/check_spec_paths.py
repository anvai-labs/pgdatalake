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
CommonMark has it, inside list items and under block-quote markers, with each
cell of a table a paragraph of its own, so that a code span, a link's brackets
and a superseded note are read where GitHub shows them. A spec cannot be
checked (exit 2) while it holds a line that markdown_blocks refuses: one that
starts an HTML block other than a comment, a setext heading, a carriage
return, a block quote that does not stand at column 0 on a line of its own,
or a heading, fence, comment, HTML block or block quote that is indented or
follows a marker. Nor one that this check cannot read as it stands: a
heading, fence, HTML block or comment starting inside a list item, a tab past
a list or block-quote marker, a run of hyphens or of equals signs after a
paragraph line inside a container, an item or a quote whose first line holds
a block, a link that runs over two lines, the title of a link reference
definition on the line after it, a comment inside a paragraph, a backtick
inside an HTML tag or an autolink, and a line whose reading would depend on
the indentation of a list item: the message names it. Other inline HTML is
not examined. Lists and block quotes hold paragraph text only.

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
# A backslash before an ASCII punctuation character, which escapes it.
ESCAPE = re.compile(r"\\([!-/:-@\[-`{-~])")
# A link title is in double or single quotes or in parentheses. Inside it a backslash
# escapes the next character. A parenthesized title holds no parenthesis, as markdown-it
# reads it: it ends at the first ")" and an unescaped "(" in it makes the link no link.
TITLE = r"""(?:[ \t]+(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|\((?:[^()\\]|\\.)*\)))?"""


def destination(depth=32, *, reference=False):
    """A link's destination without angle brackets, as in CommonMark: a run of characters
    without whitespace or control characters, in which parentheses balance, nested up to
    `depth`. A `>` or a `<` after the first character is part of the destination.
    The first character may not be `<`."""
    # Each level is one character, an escape, or a parenthesized run of the level below it,
    # so the pattern grows by one level per step. The level is embedded twice: once for the
    # first character, which may not be `<`, and once for the rest. As markdown-it reads it,
    # a bare destination ends at a space, at a control character or at 0x7f, and not at a
    # `>` or a `<` after the first character. At the end of a destination, a backslash
    # in a reference is literal. Preserve the older inline grammar here. Otherwise
    # a stray ]( can consume a live link as the title of a nonexistent outer one.
    backslash = r"\\(?:[^ \t]|(?=[ \t]|$))" if reference else r"\\[^\x20]"
    one = r"[^\x00-\x20\x7f()\\]|" + backslash
    level = one
    for _ in range(depth):
        level = one + r"|\((?:" + level + r")*\)"
    first = r"[^\x00-\x20\x7f()<\\]|" + backslash + r"|\((?:" + level + r")*\)"
    return r"(?:" + first + r")(?:" + level + r")*"


# A link target: in angle brackets, or a destination as `destination` reads one.
# In angle brackets a backslash escapes the character after it, so an escaped `>` or `<` does
# not end the target; anything else may stand in it but a line ending.
TARGET = r"""(?:<((?:[^<>\n\\]|\\.)*)>|(""" + destination() + r"""))"""
REFERENCE_TARGET = r"""(?:<((?:[^<>\n\\]|\\.)*)>|(""" + destination(reference=True) + r"""))"""
# A target on its own, to tell where a link's target ends when the whole link is not on the line.
DESTINATION = re.compile(TARGET)
# A relative link's target, after "](".
LINK = re.compile(r"\]\([ \t]*" + TARGET + TITLE + r"[ \t]*\)")
# Preserve the original block grammar. At a block start it treats a
# whitespace-only label as a definition and leaves a lone caret in prose.
# Citation reporting corrects both without changing the paragraph split.
LABEL = r"\[(?!\^)[^\]]+\]"
POSSIBLE_LABEL = r"\[(?!\^[^\]])[^\]]+\]"
BLANK_LABEL = re.compile(r"\[[ \t]+\]:")
# Only the established destination grammar can end a paragraph. The broader
# reference spelling can add a citation, never remove a line from that paragraph.
DEFINITION = re.compile(LABEL + r":[ \t]*" + TARGET + TITLE + r"[ \t]*$")
REFERENCE = re.compile(POSSIBLE_LABEL + r":[ \t]*" + REFERENCE_TARGET + TITLE + r"[ \t]*$")
# The start of a definition, its label and target: what stands past it when the definition
# is not complete on the line, as when its title runs on to the next.
DEFINITION_START = re.compile(POSSIBLE_LABEL + r":[ \t]*" + REFERENCE_TARGET)
# A definition whose target is on the next line, and the "(" that opens an
# inline link: neither can be read one line at a time when its link runs on.
DEFINITION_OPEN = re.compile(POSSIBLE_LABEL + r":[ \t]*$")
# A label and its colon, as this check reads a label: up to the first "]".
DEFINITION_LABEL = re.compile(POSSIBLE_LABEL + r"(?=:)")
# A footnote definition: a label that begins with "^". GitHub ends a paragraph with such a line
# wherever it stands and shows its text in a footnote; markdown-it-py reads a link reference
# definition where a block starts, and text after a paragraph line.
FOOTNOTE = re.compile(r"\[\^[^\]]+\]:")
# What may stand before a definition: indentation, block-quote markers and list markers.
LEAD = re.compile(r"(?:[ \t]+|(?:>[ \t]?)+|(?:[-+*]|[0-9]{1,9}[.)])[ \t]+)*")
# A definition's title on the line after it, which GitHub shows no more than the definition.
TITLE_LINE = re.compile(r"^[ \t]*(?:\"[^\"\n]*\"|'[^'\n]*'|\([^()\n]*\))[ \t]*$")
# A backtick string: one or more backticks, neither preceded nor followed by one.
BACKTICKS = re.compile(r"(?<!`)(`+)(?!`)")
# A bracket, or an escaped character, which is no bracket.
BRACKET = re.compile(r"\\.|[\[\]]")
# An escaped character and an unescaped pipe, which separates a table's cells.
PIPE = re.compile(r"\\.|\|")
# The start of an HTML tag, a processing instruction, a declaration or an autolink.
# One that holds a backtick has it as part of the tag: GitHub does not read that
# backtick as a code span's. A comment is not one: its line is refused elsewhere.
TAG_START = re.compile(r"</?[A-Za-z]|<[!?]")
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


class Definition:
    """A link reference definition: the number of its line, and what the line holds past
    its indentation and markers. GitHub shows nothing of it."""
    __slots__ = ("number", "text")

    def __init__(self, number, text):
        self.number, self.text = number, text


class Cell:
    """One cell of a table row: the number of the line it lies on, its text, and the
    offset at which it starts in the line."""
    __slots__ = ("number", "text", "at")

    def __init__(self, number, text, at):
        self.number, self.text, self.at = number, text, at


def cells_of(line):
    """The cells of a table row, each a paragraph of its own in GitHub. A pipe before
    the first cell or after the last one separates nothing."""
    row = line.text
    if r"\\|" in row:
        # Both renderers keep the pipe in its cell, even after a pair of
        # backslashes. Splitting here could pair the wrong backticks.
        raise CannotRun(cannot_read("multiple backslashes before a table pipe; "
                                    "write the literal pipe as an entity").format(number=line.number))
    pipes = [found.start() for found in PIPE.finditer(row) if found.group() == "|"]
    start, end = len(markdown_blocks.quote_prefix(row)), len(row)
    if pipes and not row[:pipes[0]].strip(" \t"):
        start = pipes.pop(0) + 1            # before the first cell
    if pipes and not row[pipes[-1] + 1:].strip(" \t"):
        end = pipes.pop() + 1               # after the last cell
    starts = [start] + [pipe + 1 for pipe in pipes]
    ends = pipes + [end]
    return [Cell(line.number, row[a:b], a) for a, b in zip(starts, ends)]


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
# A list marker with nothing after it: an item whose first line holds nothing.
BARE_ITEM = re.compile(r"^( {0,3})((?:[-+*]|[0-9]{1,9}[.)]))[ \t]*$")
# A line indented one to three spaces.
INDENTED = re.compile(r"^ {1,3}[^ ]")
# A line's indentation, its list markers and the whitespace after each: up to the content.
PREFIX = re.compile(r"(?:[-+*]|[0-9]{1,9}[.)])?(?:[ \t]+(?:[-+*]|[0-9]{1,9}[.)])?)*")
# A block-quote marker, then a tab among the whitespace that follows it.
QUOTE_TAB = re.compile(r"^ {0,3}(?:[ \t]|>[ \t]?)*>[ \t]*\t")


def definition_body(text):
    """What a line holds past its indentation and its block-quote and list markers."""
    return text[LEAD.match(text).end():]


def definition_label_mixed(body):
    """Why the label of a line shaped like a link reference definition is not plain text, or
    None when it is plain or the line is not shaped like one. This check reads a label up to the
    first "]"; markdown-it reads it with its inline rules, in which a backslash escapes, brackets
    nest and a backtick string opens a code span. A label with any of the three in it may be a
    definition for one of them and paragraph text for the other, and a paragraph that ends there
    for one runs on for the other, so that the code spans of its lines pair otherwise."""
    if body is None or body[:1] != "[" or body[1:2] == "^":
        return None
    plain = DEFINITION_LABEL.match(body)
    depth, at = 1, 1                       # the label as markdown-it's bracket count ends it
    while at < len(body) and depth:
        if body[at] == "\\":
            at += 2
            continue
        depth += (body[at] == "[") - (body[at] == "]")
        at += 1
    nested = at if depth == 0 and body[at:at + 1] == ":" else 0
    if plain is None and not nested:
        return None                        # shaped like no definition in either reading
    label = body[1:max(plain.end() - 1 if plain else 0, nested - 1)]
    if "`" in label or "[" in label or "\\" in label:
        return ("a link reference definition whose label holds a bracket, a backslash or a "
                "backtick, which GitHub and this check may not read as a definition alike; "
                "write plain text in the label")
    return None


def tabbed(text):
    """Whether a tab stands in a line's indentation, after one of its list markers, or
    after a block-quote marker. This check counts a tab as four columns; past a quote
    marker GitHub counts it from the marker's own column, which the check does not track."""
    return "\t" in PREFIX.match(text).group(0) or QUOTE_TAB.match(text) is not None


def item_of(text):
    """Return what a line gives when it is a list item's first line, else None: the content
    indentation of every item it opens, outermost first, and the rest of the line past
    the last marker.

    Markers on one line nest: "- - x" opens an item inside an item, and gives both
    content indentations. With five or more spaces after a marker the rest of the
    line is code, and the item's content is indented by one space past the marker:
    no item opens in that code, so "-     - x" opens one item. A first line that
    holds nothing after its marker gives the same indentation. A thematic break,
    such as "- ---", is no list item: CommonMark reads it as the break.
    """
    content = markdown_blocks.unindented(text)
    if content is None or markdown_blocks.thematic(content):
        return None
    rest, levels = text, ()
    while True:
        found = ITEM_START.match(rest) or BARE_ITEM.match(rest)
        if not found:
            break
        spaces = len(found.group(3)) if found.re is ITEM_START else 0
        rest = rest[found.end():]
        if not rest.strip(" \t"):
            rest = ""
            spaces = 1                   # nothing follows the marker: one column is its content's
        levels += ((levels[-1] if levels else 0) + len(found.group(1)) + len(found.group(2))
                   + (1 if spaces - 1 >= 4 else spaces),)
        if spaces - 1 >= 4:
            break                        # the rest of the line is code: no item opens in it
    return (levels, rest) if levels else None


def only_marker(text):
    """Whether a line holds nothing but indentation, block-quote markers and a list marker:
    an item whose first line holds nothing."""
    return markdown_blocks.bare_marker(text.strip(" \t>"))


def table_starts(header, delimiter):
    """Whether two lines' contents begin a table: a header row with a pipe, then a
    delimiter row with as many cells as the header, one cell included. A header row
    without a pipe is no table, whatever the next line holds: markdown-it-py asks for
    the pipe, and "---" after it is then a setext heading."""
    return (header is not None and delimiter is not None
            and markdown_blocks.delimiter_row(delimiter) and not markdown_blocks.blank(header)
            and "|" in header and cells_in(header) == cells_in(delimiter))


def within(text, item):
    """The line as it stands in a list item whose content is indented `item` spaces, when the
    line lies in it; else the line itself."""
    return text[item:] if item is not None and indentation(text) >= item else text


def cannot_tell(what):
    return (f"line {{number}}: {what}, where this check cannot tell whether it continues the "
            "paragraph; write it at column 0, or leave a blank line before it")


OWN = "own"    # the line is a block of its own; the next line starts a new paragraph
CODE = "code"  # the line is code inside its item; the next line starts a new paragraph


def block_shaped(rest):
    """Whether a line's content begins a block other than a paragraph: a fence, a heading,
    a comment, an HTML block, a list item or a thematic break."""
    return bool(markdown_blocks.starts(rest) or markdown_blocks.list_item(rest)
                or markdown_blocks.thematic(rest) or markdown_blocks.bare_marker(rest))


def cannot_read(what):
    return f"line {{number}}: {what}"


def lazy_indented(blocks, index, shift, unsure, quoted=False):
    """How to read a lazy line indented four columns or more.

    The line lies outside the list item or the quotes its paragraph lies in,
    and CommonMark reads it there: plain text continues the paragraph, and
    under a list item the start of a block ends it and stands alone. Under a
    block quote a nested quote reads the same line as ending the paragraph when
    it begins a block, whatever its indentation, so such a line is refused.
    Where the container's indentation is not known, an indented line is
    refused as well. A tab takes the four columns it takes for indentation(),
    so the line is cut by columns and not by characters.
    """
    text = blocks[index].text.expandtabs(4)
    number = blocks[index].number
    if not shift:
        if unsure:
            raise CannotRun(cannot_tell("a line indented four spaces or more follows a paragraph line")
                            .format(number=number))
        return False                      # plain text, indented: it continues the paragraph
    rest = markdown_blocks.unindented(text[min(indentation(text), shift):])
    shaped = rest is not None and block_shaped(rest)
    if not quoted:
        return OWN if shaped else False    # a block begins outside the item, and stands alone
    bare = markdown_blocks.unindented(text.lstrip(" \t"))
    if shaped or (bare is not None and block_shaped(bare)):
        raise CannotRun(cannot_tell("a line indented four spaces or more that begins a block "
                                    "follows a paragraph line under a block quote").format(number=number))
    return False


def quote_begins(blocks, index):
    """A block quote begins on the line. What stands past its markers is read inside it:
    a thematic break is a block of its own and a line that holds nothing opens no
    paragraph, so the line begins none. Indented code there is a line of code. A list
    item, which this check reads only outside quotes, is refused."""
    content = content_of(blocks[index].text)
    if markdown_blocks.list_item(content) or markdown_blocks.bare_marker(content):
        raise CannotRun(cannot_read("a block quote begins with a list item; write its text after "
                                    "the quote marker").format(number=blocks[index].number))
    if markdown_blocks.thematic(content) or not content.strip(" \t"):
        return OWN                        # a thematic break inside the quote, or only a marker
    return True


def item_begins(blocks, index, content):
    """The line begins a list item that starts a block. What stands past its last marker is
    read inside the item, as its first line: paragraph text, or a nested item. A marker
    followed by five spaces or more makes that first line an indented code block, so the
    line is returned as code. The start of a heading, fence, HTML block or comment there, a
    thematic break and a bare nested marker are refused."""
    rest, markers = content, 0
    while True:
        found = ITEM_START.match(rest)
        if not found:
            break
        if len(found.group(3)) - 1 >= 4:
            return CODE                  # the item's first line is an indented code block
        rest, markers = rest[found.end():], markers + 1
    if (markdown_blocks.starts(rest) or markdown_blocks.thematic(rest) or markdown_blocks.bare_marker(rest)
            or (markers > 1 and not rest.strip(" \t"))):
        raise CannotRun(cannot_read("a list item whose first line holds a thematic break, the "
                                    "start of a heading, code fence, HTML block or comment, or "
                                    "nothing but markers; write a word after the marker")
                        .format(number=blocks[index].number))
    return True


def begins_block(blocks, index, state, open_):
    """Whether the text line at `index` begins a block, and with it a paragraph.

    `state` describes the paragraph so far: the number of block-quote markers
    it lies under, the content indentation of the list item it lies in (None
    when it lies in none), whether it may lie in a list item whose
    indentation is not known, and the width of its first line's block-quote
    prefix, and the content indentation of every open list item, outermost
    first. `open_` says whether a paragraph is open before the line. A line
    begins a block inside its list item and under its quote markers, where the
    line is read. On a lazy line, which lies outside them, a list item begins
    a block unless it lies four columns or more past the item that holds its
    list, where GitHub takes it as text that continues the paragraph. A list
    item there that is code where the line lies, four columns or more past
    the item that holds the line or from column 0, is code: GitHub has ended
    the paragraph there. Where the answer would depend on an indentation
    that is not known, the line is refused.
    """
    text = blocks[index].text
    quoted, item, unsure = state[:3]
    holds = state[4][-2] if len(state[4]) > 1 else 0   # the item the paragraph's list lies in
    held = [indent for indent in state[4] if indent <= indentation(text)]
    if held:
        # Indented four columns or more in the file, markdown_blocks, which does not follow
        # list items, reads it as text: inside the item it is a block that stays open, or
        # stands alone, where this check would read on.
        inside = markdown_blocks.unindented(within(text, held[-1]))
        if inside is not None and markdown_blocks.starts(inside):
            raise CannotRun(cannot_read("a heading, code fence, HTML block or comment inside a "
                                        "list item; start each at column 0, on a line of its own")
                            .format(number=blocks[index].number))
    markers = markdown_blocks.quote_markers(text)
    if item is None:
        # A line with fewer markers than its paragraph lies outside the inner quotes, as a
        # lazy line does: there any list item begins a block, not only one that can interrupt.
        line, lazy = text, bool(quoted) and markers < quoted
        if markers > quoted:
            return quote_begins(blocks, index)   # a block quote begins, or a nested one
        if lazy and indentation(text) >= 4:
            return lazy_indented(blocks, index, state[3], unsure, quoted=True)
    elif markers:
        return quote_begins(blocks, index)       # a block quote begins outside the item
    else:
        lazy = indentation(text) < item       # outside the item: a lazy line for it
        line = within(text, item)
    content = content_of(line)
    if lazy and indentation(text) >= 4:
        # Indented four columns or more, read where the lazy line lies. A space and then a
        # tab take four columns too, which markdown_blocks, asked for spaces alone, does not see.
        bare = markdown_blocks.unindented(text.lstrip(" \t"))
        if bare is not None and markdown_blocks.thematic(bare):
            return lazy_indented(blocks, index, item, False)   # a break wins over a list item
        if bare is not None and markdown_blocks.list_item(bare):
            if indentation(text) - holds >= 4:
                return False              # four past the item its list lies in: it continues the paragraph
            if indentation(text) - (held[-1] if held else 0) >= 4:
                return CODE               # code inside the item that holds it, or at top level: no item
            return item_begins(blocks, index, bare)
        return lazy_indented(blocks, index, item, False)
    if content is None:                   # indented four inside the item: it continues the paragraph
        if unsure:
            raise CannotRun(cannot_tell("a line indented four spaces or more follows a paragraph line")
                            .format(number=blocks[index].number))
        return False
    run = content.strip(" \t")
    if run and open_ and not lazy and (run.strip("-") == "" or run.strip("=") == ""):
        # A run of hyphens or of equals signs after a paragraph line, in the paragraph's own
        # list item or block quote, is that paragraph's setext heading in GitHub, as it is at
        # top level after an ordered item that continued the paragraph. markdown_blocks
        # refuses the other underlines.
        raise CannotRun(cannot_read("a line of hyphens or of equals signs after a paragraph "
                                    "line, which GitHub reads as a setext heading; write an "
                                    "ATX heading, or leave a blank line before the line")
                        .format(number=blocks[index].number))
    if not content or markdown_blocks.bare_marker(content):
        return OWN                        # a line that holds only a marker
    if markdown_blocks.thematic(content):
        return OWN                        # a thematic break
    if not markdown_blocks.list_item(content):
        return False
    if lazy:
        return item_begins(blocks, index, content)   # a list item on a lazy line begins a block
    if markdown_blocks.interrupting_item(content) or not open_:
        return item_begins(blocks, index, content)   # a bullet, or an ordered item numbered 1
    if item is None and unsure:
        raise CannotRun(cannot_tell("an ordered list item with a number other than 1 follows a "
                                    "paragraph line").format(number=blocks[index].number))
    return False                          # at top level, inside a block quote or inside the item


def table_ends(blocks, index, state, paragraph):
    """Whether the text line at `index` is the delimiter row of a table whose header row is the
    line before it, in the paragraph so far, as markdown-it-py reads it: the two rows must
    form a table by their cells, lie under the same block-quote markers, and the delimiter
    row must lie in the list item the paragraph lies in. Raises CannotRun where the list
    item's indentation is not known."""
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
    # Inside a list item the delimiter row must lie in the item. The header row may lie
    # outside it, on a lazy line. GFM can keep that table inside the item.
    return indentation(blocks[index].text) >= item


def reference_header(blocks, position, state, after_code, body):
    """May this definition-shaped line safely be left for the table reader?"""
    line = blocks[position]
    if position + 1 == len(blocks):
        return False
    following = blocks[position + 1].text
    # GitHub also accepts a one-column alignment row without any pipes.
    # Check the delimiter independently of the paragraph reader's cell count.
    delimiter = following[len(markdown_blocks.quote_prefix(following)):].lstrip(" \t")
    if not markdown_blocks.delimiter_row(delimiter):
        return False
    # Check ambiguity before comparing counts. An escaped pipe can create
    # either an apparent match or an apparent mismatch between the rows.
    if "\\|" in line.text:
        raise CannotRun(cannot_read("an escaped pipe makes the table header ambiguous; "
                                    "leave a blank line after the definition or reword the header")
                        .format(number=line.number))
    # A blank label cannot define a link. It can still be a header.
    if not body.startswith("[") or "]:" not in body:
        return False
    # A bare marker, underline or thematic break can take precedence
    # over a one-column table even when the cell counts agree.
    if (not delimiter.strip("- \t") or markdown_blocks.list_item(delimiter)
            or re.search(r"[^\S \t]", line.text)
            or not table_ends(blocks, position + 1, place(line.text, state, after_code), [line])):
        raise CannotRun(cannot_read("possible reference and table header disagree; "
                                    "leave a blank line after the definition or reword the header")
                        .format(number=line.number))
    return True


def leaves_table(text, item=None, quoted=0):
    """Whether a line ends the table before it: it lies outside the list item the table is
    in, does not carry the table's own block-quote markers, is code, or begins another
    block, each read inside that item or past those markers."""
    if markdown_blocks.quote_markers(text) != quoted:
        return True                        # a block quote begins, or the row leaves it
    if item is not None and indentation(text) < item:
        return True                        # outside the item the table lies in
    content = markdown_blocks.unindented(within(text, item)) if item is not None else content_of(text)
    if content is None:
        return True                        # code, which the caller reads as standing alone
    # A plain line after the rows is one more row, a link reference definition included.
    return (markdown_blocks.list_item(content) or markdown_blocks.thematic(content)
            or markdown_blocks.bare_marker(content) or markdown_blocks.starts(content) is not None
            or "<!--" in content)


def place(text, state, after_code):
    """Return the state for a paragraph whose first line is `text`, given the block before it.

    The list item the line lies in is the innermost one the block before it
    lay in that still holds the line, or one the line begins itself, measured
    from that item's content. A line indented one to three columns outside
    every item may lie in an item whose indentation is not known, as may one
    that follows a line of code. The block-quote markers are the line's own,
    with the width of their prefix. The last element is every open item's
    content indentation, outermost first.
    """
    quoted = markdown_blocks.quote_markers(text)
    held = tuple(indent for indent in state[4] if indent <= indentation(text))
    item = held[-1] if held else None
    first = item_of(within(text, item)) if item is not None else item_of(text)
    width = len(markdown_blocks.quote_prefix(text))
    if first is not None:
        # Every item the line opens goes on the stack, outermost first.
        stack = held + tuple((item or 0) + level for level in first[0])
        return quoted, stack[-1], False, width, stack
    unsure = item is None and (bool(INDENTED.match(text)) or after_code)
    return quoted, item, unsure, width, held


def still_open(open_items, text):
    """The list items a line that stands alone leaves open, outermost first: those it lies
    in, and the one it begins. An item the line begins inside another is measured inside
    that item, as place() measures it: item_of counts from the line's first column, which
    is the outer item's content, not column 0 of the file."""
    held = tuple(indent for indent in open_items if indent <= indentation(text))
    first = item_of(within(text, held[-1])) if held else item_of(text)
    return held + tuple((held[-1] if held else 0) + level for level in first[0]) \
        if first is not None else held


def paragraphs(blocks, extra):
    """Return the text Lines of each paragraph, in order.

    Record additional reference destinations by line number in extra.
    They remain part of the ordinary input to inline processing.

    A paragraph is a run of text lines with no blank line. It also ends where
    a block begins, as CommonMark has it: a list item that can interrupt a
    paragraph (a bullet, or an ordered item numbered 1), a thematic break, a
    block quote with a deeper marker than the paragraph lies under, a table,
    each of whose cells is a paragraph of its own until a blank line or a line
    that begins another block, or a line that holds only a marker. An ordered
    item with another number and an indented line do not end one at top level
    or inside a block quote. On a lazy line, which lies outside the list item
    or the quotes the paragraph lies in, a list item indented less than four
    columns begins a block, and plain text continues the paragraph while the
    start of a block ends it. A line with fewer quote markers continues a
    quoted paragraph lazily. A line that is code stands alone: indented four
    columns past the list item it lies in, or four past a quote marker, each
    where no paragraph is open, since an open paragraph takes an indented
    line as its text. The list item a line lies in is known from the lines
    before it, across blank lines and lines of code, and ends at a line
    outside it. Where it is not known, the shapes that would depend on it are
    refused; so are a tab past a list or block-quote marker, and a
    heading, code fence, HTML block or comment inside a list item.
    """
    open_items = ()                       # content indentation of each list item the next line may lie in
    found = []                            # the paragraphs
    paragraph, state, table, quoted, after_code = [], None, False, 0, False
    table_item = None                    # item indentation before reading a table header
    delimiter_line = 0                   # latest possible delimiter treated as prose
    pending_definition = None            # definition since the last separator
    defined = False                      # the preceding definition still allows a title
    empty = False                        # the block before was a list item that holds nothing yet
    for position in range(len(blocks) + 1):
        line = blocks[position] if position < len(blocks) else None
        text = line.text if line is not None else ""
        fresh = (0, open_items[-1] if open_items else None, False, 0, open_items)
        held = state if state is not None else fresh
        markers = markdown_blocks.quote_markers(text)
        # The width of the block-quote markers a line leaves out before a quoted paragraph.
        # Indented four past a quote marker is code where no paragraph is open, or where a
        # deeper quote begins. An open paragraph takes any other indented line as its text.
        new_block = not paragraph or markers > held[0]
        past = markdown_blocks.code_after_marker(text) if new_block else False
        # The innermost open item the line lies in; a line outside an item ends it, and its
        # indentation then counts from the item below, if any.
        held_by = next((indent for indent in reversed(open_items) if indent <= indentation(text)), None)
        indented = indentation(text) - (held_by or 0)
        code = line is not None and line.kind == "text" and (
            past or indented >= 4 and not paragraph)
        # A blank line, and a line that holds nothing past its block-quote markers: both end a
        # paragraph in GitHub, however wide the second one's indentation is.
        quiet = markdown_blocks.blank(text) or markdown_blocks.quote_blank(text)
        # Check a possible adjacent title before treating indentation as code.
        # A title can itself span lines, hiding a following definition.
        lead = text[len(markdown_blocks.quote_prefix(text)):].lstrip(" \t")
        # A later table can make GFM retain an earlier definition as
        # prose. Its backticks can then pair with the intervening lines.
        delimiter = markdown_blocks.delimiter_row(lead)
        if line is None or quiet or line.kind != "text":
            pending_definition = None
        elif pending_definition is not None and delimiter:
            raise CannotRun(cannot_read(
                "a reference definition may be prose before a table; "
                "leave a blank line before the table").format(number=pending_definition))
        if defined and lead and lead[0] in "\"'(" and (
                TITLE_LINE.match(lead) or title_spans(lead, 0)
                or "\\" in lead or "`" in lead or NOTE.search(lead)):
            raise CannotRun(cannot_read("the title of a link reference definition on the line after "
                                        "it; write the definition on one line")
                            .format(number=line.number))
        after_extra = line is not None and line.number - 1 in extra
        adjacent = after_extra or (found and isinstance(found[-1], Definition) and line is not None
                                   and found[-1].number + 1 == line.number)
        if adjacent and not quiet and (indented >= 4 or markdown_blocks.code_after_marker(text)):
            # cmark-gfm can keep reading the definition's paragraph where
            # markdown-it starts code. Pairing spans across that boundary
            # or skipping the apparent code can both hide a live link.
            raise CannotRun(cannot_read("possible indented code immediately after a reference "
                                        "definition; leave a blank line before code or unindent prose")
                            .format(number=line.number))
        if (adjacent and markdown_blocks.list_item(lead)
                and not markdown_blocks.interrupting_item(lead)):
            raise CannotRun(cannot_read("ambiguous list marker immediately after a reference "
                                        "definition; leave a blank line before the list")
                            .format(number=line.number))
        if line is None or line.kind != "text" or quiet or code:
            if paragraph:
                found.append(paragraph)
            paragraph, state, table = [], None, False
            defined = False              # a title must be on the very next line
            after_code = bool(code) and not past
            if line is None:
                return found
            if line.kind != "text":
                open_items = ()            # a block at column 0 ends any list
            elif quiet:
                if empty:
                    open_items = ()        # an item that holds nothing yet ends at a blank line
            else:
                open_items = still_open(open_items, text)
                if past and only_marker(text):
                    empty = True            # a marker, then spaces only: an item that holds nothing yet
            if markdown_blocks.quote_markers(text):
                open_items = ()            # a quote line lies outside every item: the list has ended
            continue                        # a blank line, another block, or a line of code
        defined, empty = False, False
        if markdown_blocks.quote_markers(text):
            open_items = ()                # a quote line lies outside every item: the list has ended
        if tabbed(text) and (held_by is not None or ITEM_START.match(text)
                            or QUOTE_TAB.match(text)):
            # An item's content is found by counting columns, a tab as four: a line that
            # holds one would be cut in the wrong place.
            raise CannotRun(cannot_read("a tab in the indentation of a list item's line, or "
                                        "after a list or block-quote marker; write spaces")
                            .format(number=line.number))
        if paragraph and "]:" in text:
            # A split label can make the next definition look like a paragraph
            # continuation. Refuse at its opener, before reading any spans.
            first = definition_body(paragraph[0].text)
            if first.startswith("["):
                close = next((m for item in paragraph for m in BRACKET.finditer(item.text)
                              if m[0] == "]"), None)
                if close is None:
                    close = next((m for m in BRACKET.finditer(text) if m[0] == "]"), None)
                    if close and text.startswith(":", close.end()):
                        raise CannotRun(cannot_read("a reference label may run over two lines; "
                                                    "write the definition on one line")
                                        .format(number=paragraph[0].number))
        body = definition_body(text)
        # An escaped or split label need not match DEFINITION_LABEL.
        # Only a plain closed label without a colon rules it out here.
        possible = body.startswith("[") and not re.match(r"\[[^\\\[\]]*\](?!:)", body)
        if table and not leaves_table(text, open_items[-1] if open_items else None, quoted):
            if possible and table_item is not None and indentation(text) < table_item:
                raise CannotRun(cannot_read(
                    "a possible definition may leave a list containing a table; "
                    "leave a blank line before the definition").format(number=line.number))
            found.extend([cell] for cell in cells_of(line))   # each cell of a row stands alone
            open_items = still_open(open_items, text)
            continue
        table = False
        if paragraph and table_ends(blocks, position, state, paragraph):
            header = paragraph.pop()       # each cell of the header row is a paragraph of its own
            if paragraph:
                found.append(paragraph)
            found.extend([cell] for cell in cells_of(header))
            # An unindented header can be a lazy continuation of a list.
            # Remember the original item even if still_open drops it.
            table_item = state[1]
            paragraph, state, table, quoted = [], None, True, state[0]
            open_items = still_open(open_items, blocks[position - 1].text)
            found.append([line])
            continue
        begins = begins_block(blocks, position, state or fresh, bool(paragraph))
        if (possible and paragraph and markdown_blocks.list_item(lead)
                and not markdown_blocks.interrupting_item(lead)):
            # GFM can end a one-column table where the paragraph
            # reader still sees prose and ignores this list marker.
            raise CannotRun(cannot_read(
                "an ordered list definition may continue the paragraph; "
                "leave a blank line before the list").format(number=line.number))
        if possible and paragraph and paragraph[0].number <= delimiter_line:
            # GFM may have ended a table inside a list or quote. The
            # apparent continuation can define a link, even after data rows.
            raise CannotRun(cannot_read(
                "a possible definition follows an ambiguous table delimiter; "
                "leave a blank line before the definition").format(number=line.number))
        label = DEFINITION_LABEL.match(body)
        if label:
            if len(label[0][1:-1].encode("utf-8")) > 999:
                raise CannotRun(cannot_read("a reference label exceeds 999 UTF-8 bytes; "
                                            "shorten the label").format(number=line.number))
            if re.search(r"[\x00-\x08\x0b-\x1f\x7f]", body):
                # cmark-gfm and markdown-it disagree on whether DEL ends a bare target.
                raise CannotRun(cannot_read("a control character in a possible reference definition; "
                                            "remove the control character").format(number=line.number))
            if adjacent and BLANK_LABEL.match(definition_body(blocks[position - 1].text)):
                # The old block grammar splits after a blank label, but
                # prose may continue and make the next definition literal.
                raise CannotRun(cannot_read(
                    "a possible definition immediately after a blank label; "
                    "leave a blank line before the definition").format(number=line.number))
            if adjacent:
                prefix = LEAD.match(blocks[position - 1].text).group()
                if prefix and prefix != LEAD.match(text).group():
                    raise CannotRun(cannot_read(
                        "ambiguous continuation after a prefixed reference definition; "
                        "leave a blank line between definitions").format(number=line.number))
        if FOOTNOTE.match(body):
            # GitHub ends a paragraph with the line wherever it stands: where a block starts,
            # after a paragraph line, on a lazy line of a list item, under a quote marker. Read
            # as text of one paragraph, the backtick strings of the lines around it paired across
            # it, and a live link of the note went unreported.
            raise CannotRun(cannot_read(
                "a footnote definition, with which GitHub ends a paragraph wherever the line "
                "stands; this check cannot read the note; write it in the text")
                .format(number=line.number))
        # Leave headers in the paragraph. The delimiter row splits them
        # into cells before any backticks are paired.
        header = reference_header(blocks, position, state or fresh, after_code, body)
        blank = BLANK_LABEL.match(body)
        if (blank or body.startswith("[^]:")) and ("`" in body or NOTE.search(body)):
            raise CannotRun(cannot_read("a backtick or note marker beside a blank or caret-only "
                                        "label; use a plain label or write the example in a fence")
                            .format(number=line.number))
        following = after_extra and not header and possible
        if following:
            if extra[line.number - 1].endswith("\\"):
                raise CannotRun(cannot_read("possible second definition after a literal trailing "
                                            "backslash; leave a blank line between definitions")
                                .format(number=line.number))
            if not DEFINITION.match(text) or blank or "`" in text or NOTE.search(text):
                raise CannotRun(cannot_read("possible second definition after a caret-only "
                                            "label; leave a blank line between definitions")
                                .format(number=line.number))
        # Check plain definitions after a caret label with the same label,
        # target and title rules. Only a real block can end the paragraph.
        if begins != CODE and (not paragraph or begins or following) and not header:
            # Where a block starts, a link reference definition is read from its label,
            # past the markers of a list item or a block quote; GitHub shows nothing of it.
            mixed = definition_label_mixed(body)
            if mixed is not None:
                raise CannotRun(cannot_read(mixed).format(number=line.number))
            if DEFINITION_OPEN.match(body):
                raise CannotRun(cannot_read("names a reference without its target; write a "
                                            "definition on one line").format(number=line.number))
            start = DEFINITION_START.match(body)
            reference = REFERENCE.match(body)
            definition = DEFINITION.match(body)
            if definition and not reference:
                # A tab absorbed by the older grammar can make part of an
                # unfinished title look like the end of a destination.
                raise CannotRun(cannot_read("ambiguous reference destination; "
                                            "percent-encode the backslash").format(number=line.number))
            if definition and not following:
                if paragraph:
                    found.append(paragraph)
                found.append(Definition(line.number, body))
                if not blank:
                    pending_definition = line.number
                paragraph, table, state, after_code = [], False, None, False
                defined = not body[start.end():].strip(" \t")  # no title on this line
                open_items = still_open(open_items, text)
                continue
            if reference and not blank:
                # This match adds an obligation only. Do not clear paragraph,
                # consume the line or change how subsequent blocks start.
                if "`" in body or NOTE.search(body):
                    raise CannotRun(cannot_read("a backtick or note marker in a reference ending "
                                                "in a literal backslash; percent-encode the backslash")
                                    .format(number=line.number))
                extra[line.number] = target_of(reference)
                defined = not body[start.end():].strip(" \t")
            elif start is not None:
                # A definition whose title opens on the line and does not close there: it runs
                # on to the next lines, which GitHub shows nowhere, so the line is refused.
                rest = re.match(r"[ \t]+", body[start.end():])
                if rest is not None:
                    at = start.end() + rest.end()
                    if at < len(body) and body[at] in "\"'(" and title_spans(body, at):
                        raise CannotRun(cannot_read("the title of a link reference definition "
                                                    "runs over two lines; write the definition on "
                                                    "one line").format(number=line.number))
        if begins:
            if paragraph:
                found.append(paragraph)
            paragraph = []
            state = place(text, state or fresh, False) if begins in (OWN, CODE) else (state or fresh)
            if begins in (OWN, CODE):
                open_items = state[4]
                empty = begins == OWN and only_marker(text)
        if begins in (OWN, CODE):
            after_code = False
            continue                        # a heading, a fence, a comment, a break or code holds no text
        if not paragraph:
            state = place(text, state or fresh, after_code)
        if delimiter:
            delimiter_line = line.number
        paragraph.append(line)
        after_code = False
        open_items = state[4]


def escaped(text, at):
    """Whether the character at `at` is preceded by an odd number of backslashes, which
    keeps a backtick from opening a code span."""
    backslashes = len(text[:at]) - len(text[:at].rstrip("\\"))
    return backslashes % 2 == 1


def bracket_depth(text):
    """The number of "[" that `text` leaves unclosed: what follows may be link text."""
    depth = 0
    for found in BRACKET.finditer(text):
        depth += (found.group() == "[") - (found.group() == "]")
    return depth


def inline(blocks, extra):
    """Return (spans, opened, starts, cells, definitions, ahead) for the text lines of a Markdown
    text. Pass extra through to collect additional targets without changing the spans.

    spans maps a line number to the (start, end) offsets of the line that lie
    inside code spans. A code span opens with a backtick string and closes with
    the next backtick string of the same length, over the lines of one
    paragraph, as GitHub pairs them. One backslash before a string escapes its
    first backtick only: a string of one backtick then opens nothing and still
    closes a span, and a longer one opens a span one backtick shorter: an opener that finds no closer is literal
    and marks the paragraph scanned, and a later opener whose length the scan
    cache last saw at or before it is literal too, so a span opened after an
    unmatched string is not paired across a shorter string the cache has
    forgotten. Each cell of a table row is a paragraph of its own. opened maps
    a line number to the number of "[" that its paragraph's earlier lines
    leave unclosed before it: what follows is link text. starts holds the
    number of every line that begins a paragraph, or stands alone: nothing
    before it continues into it. cells maps the number of a table row's line to
    the offsets at which its cells begin. definitions maps the number of a link
    reference definition's line to what it holds past its indentation and markers.
    ahead maps the number of a line that holds a "[", then a code span, then a
    backtick string that pairs with none to why its line is refused: GitHub reads a
    bracket's link text ahead of the text after it, and may leave that span unformed
    where this pass forms it. prose() refuses the line when it reaches it, after a
    refusal of the line's own.
    """
    spans, opened, starts, cells, definitions, ahead = {}, {}, set(), {}, {}, {}
    for paragraph in paragraphs(blocks, extra):
        if isinstance(paragraph, Definition):
            starts.add(paragraph.number)
            definitions[paragraph.number] = paragraph.text
            continue
        starts.add(paragraph[0].number)
        if isinstance(paragraph[0], Cell):
            cells.setdefault(paragraph[0].number, []).append(paragraph[0].at)
        # A cell starts part-way along its line: its offsets are counted from there.
        at = [getattr(item, "at", 0) for item in paragraph]
        # Each run: its line, start, length, end, whether it can open a span and whether it
        # can close one. A run preceded by one backslash closes a span as it stands: GitHub
        # finds a closer in the raw text, backslash and all. As an opener, the backslash and
        # one backtick are an escape, and the rest of the run, if any, opens with one backtick
        # fewer, at the next column.
        runs = []
        for number, item in enumerate(paragraph):
            for found in BACKTICKS.finditer(item.text):
                start, length = found.start(), len(found.group(1))
                if escaped(item.text, start):
                    runs.append((number, start, length, found.end(), False, True))
                    if length > 1:
                        runs.append((number, start + 1, length - 1, found.end(), True, False))
                else:
                    runs.append((number, start, length, found.end(), True, True))
        # GitHub's pairing (markdown-it rules_inline/backticks.py): a cache of the
        # last position seen of each length, and a flag once a scan reached the end.
        # Positions are run indices, which keep the order the comparison needs.
        here = {}                              # a line of the paragraph: its code spans
        cache, scanned, pending = {}, False, 0
        openers, stray = [], None              # the runs that open spans; the first with no closer
        while pending < len(runs):
            length = runs[pending][2]
            if not runs[pending][4] or scanned and cache.get(length, 0) <= pending:
                pending += 1                  # literal: an escaped backtick, or no closer after it
                continue
            closed = None
            for k in range(pending + 1, len(runs)):
                if not runs[k][5]:
                    continue                  # the rest of an escaped run: no closer sees it
                if runs[k][2] == length:
                    closed = k
                    break
                cache[runs[k][2]] = k         # a different length: an upper limit for its closer
            if closed is None:
                scanned = True                # scanned to the end, no closer of this length
                if stray is None:
                    stray = pending
                pending += 1
                continue
            openers.append(pending)
            first, last = runs[pending], runs[closed]
            for k in range(first[0], last[0] + 1):
                here.setdefault(k, []).append(
                    (first[1] if k == first[0] else 0,
                     last[3] if k == last[0] else len(paragraph[k].text)))
            # Past the closer. An escaped run that closed the span was read whole: the
            # entry for what is left of it after the escape belongs to no further opener.
            pending = closed + (2 if not runs[closed][4] and runs[closed][2] > 1 else 1)
        if stray is not None and openers:
            # GitHub reads a bracket's link text ahead of the text after it, and a backtick string
            # with no closer in that look-ahead marks the paragraph scanned from the bracket on. A
            # code span this check opens between the two, GitHub may leave unformed, and what the
            # span blanks here it shows there. A bracket inside a code span is code in both. The
            # line is kept, not raised: a superseded section reads none of it, and a later
            # paragraph's must not be lost behind it.
            for k, item in enumerate(paragraph):
                bracket = item.text.find("[")
                while bracket >= 0:
                    if not escaped(item.text, bracket) and not inside(here.get(k, []), bracket):
                        before = sum((run[0], run[1]) < (k, bracket) for run in runs)
                        if any(before <= first < stray for first in openers):
                            ahead[item.number] = (
                                "holds a \"[\", then a code span, then a backtick string that "
                                "pairs with none; GitHub reads a bracket's link text ahead of "
                                "the code spans after it and may leave that span unformed, "
                                "where this check would form it; take the stray backtick out "
                                "or escape it")
                    bracket = item.text.find("[", bracket + 1)
        depth = 0
        for k, item in enumerate(paragraph):
            own = here.get(k, [])
            spans[item.number] = spans.get(item.number, []) + [(a + at[k], b + at[k]) for a, b in own]
            opened[item.number] = depth
            depth += bracket_depth(blank_spans(item.text, own))
    # A line in no paragraph stands alone: nothing before it continues into it.
    in_paragraph = set(opened)
    starts.update(line.number for line in blocks if line.kind == "text" and line.number not in in_paragraph)
    return spans, opened, starts, cells, definitions, ahead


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


def unreadable_inline(text, spans):
    """Why a line of paragraph text cannot be read as it stands, or None: it holds an
    HTML comment, which GitHub ends at its closer wherever it starts; a backtick inside an
    HTML tag or an autolink, where GitHub reads it as part of the tag and not as a code
    span's; a backtick inside the target or the title of a link or image, where GitHub reads
    it as part of the link and this check would pair it as a code span's; a code span inside
    the parentheses of a link or image; or a backtick after the "(" of a link or image that
    is not whole on the line, which GitHub may read as part of a link that runs on over the
    line's end. A line that stands alone is read as code and is not examined."""
    if "<!--" in text:
        return "holds an HTML comment inside a paragraph; write comments on lines of their own"
    for start, end in tags(text, spans):
        if "`" in text[start:end]:
            return ("holds a backtick inside an HTML tag or an autolink, where GitHub reads "
                    "it as part of the tag; take it out")
    for opened in open_links(text):
        link = LINK.match(text, opened)
        if link is not None and "`" in link.group(0)[2:]:
            return ("holds a backtick inside the target or title of a link or image, where "
                    "GitHub reads it as part of the link; take it out")
    # With the code spans blanked, a link may match across one, the spaces standing in for the
    # code making a target or title. GitHub reads no link across a code span: refuse the line.
    for link in LINK.finditer(blank_spans(text, spans)):
        if any(start < link.end() and link.start() < end for start, end in spans):
            return ("holds a code span inside a link, where this check cannot say what GitHub "
                    "reads; write the code span outside the link")
    # A link that is not whole on the line may run on over its end in GitHub, a title over two
    # lines, which then reads a backtick after its "(" as part of the link. This check would
    # pair that backtick with one on a later line, and the span would blank the lines between,
    # the link among them. Refuse the line, whatever stands after the "(". A "(" inside a code
    # span is code, as GitHub reads it: no link opens there.
    for opened in open_links(text):
        if (not inside(spans, opened) and LINK.match(text, opened) is None
                and "`" in text[opened + 2:]):
            return ("holds a backtick after the \"(\" of a link that does not close on the line, "
                    "where GitHub may read it as part of the link; write the link on one line "
                    "or take the backtick out")
    return None


def angle_end(text, start):
    """The index of the `>` that closes the target that starts at `<`, a backslash escaping
    the character after it; None when the line has none."""
    offset = start + 1
    while offset < len(text):
        if text[offset] == "\\":
            offset += 2
        elif text[offset] == ">":
            return offset
        else:
            offset += 1
    return None


def title_spans(text, start):
    """Whether a title that opens at `start` of a line runs on past it. A `"` or `'` title
    closes at the next unescaped quote of its kind, a `(` title at the next unescaped `)`,
    where an unescaped `(` makes it no title at all; a backslash escapes the next character.
    True when the closer is not on the line and nothing makes it no title."""
    closer = ")" if text[start] == "(" else text[start]
    offset = start + 1
    while offset < len(text):
        char = text[offset]
        if char == "\\":
            offset += 2
            continue
        if char == closer:
            return False                   # closes on the line
        if text[start] == "(" and char == "(":
            return False                   # an unescaped `(` in it: no title, no link
        offset += 1
    return True


def open_links(text):
    """The offsets of the `](` of a line that may open an inline link: a `]` escaped by an
    odd number of backslashes is literal, and one escaped by an even number is not."""
    at = text.find("](")
    while at >= 0:
        if not escaped(text, at):
            yield at
        at = text.find("](", at + 1)


def broken_link(text):
    """Why the links of a line cannot be read, or None.

    An inline link whose ")" is not on the line runs on over the next lines, and so does a
    link whose title opens on the line and does not close there, however the parentheses
    after it balance. A reference whose target is on the next line is refused where its
    block starts, in paragraphs().
    """
    for opened in open_links(text):
        if LINK.match(text, opened):
            continue                       # a whole link on the line: its parentheses are its own
        depth, offset = 1, opened + 2
        start = offset
        while start < len(text) and text[start] in " \t":
            start += 1
        angle = start if start < len(text) and text[start] == "<" else -1
        while depth and offset < len(text):
            if text[offset] == "\\":
                offset += 2
                continue
            if offset == angle:
                # A target in angle brackets at the start of the destination: GitHub reads to
                # its `>`, whatever stands between, so its parentheses are not the link's own.
                closed = angle_end(text, offset)
                if closed is not None:
                    offset = closed + 1
                    continue
            depth += (text[offset] == "(") - (text[offset] == ")")
            offset += 1
        if depth:
            return ("opens a link it does not close; write a link's brackets, target and "
                    "title on one line")
        # The parentheses balance, yet no whole link stands here. A title that opens
        # after the target and does not close on the line runs on to the next line.
        target = DESTINATION.match(text, start)
        if target is not None:
            rest = re.match(r"[ \t]+", text[target.end():])
            if rest is not None:
                title = target.end() + rest.end()
                if title < len(text) and text[title] in "\"'(" and title_spans(text, title):
                    return ("opens a link it does not close; write a link's brackets, "
                            "target and title on one line")
    return None


def tags(text, spans):
    """Yield (start, end) for each HTML tag or autolink of a line: the offset of its
    `<` and of the character after its `>`. A quoted attribute value does not end the
    tag at its `>`. A tag that starts inside a code span is not one: GitHub pairs the
    span's backticks before it reads a tag there, and a tag that holds a span's
    opening backtick starts before it, outside the span. A tag that does not close on
    the line runs to the line's end: prose() refuses the next line of the paragraph
    when it holds a backtick or a note's marker, since the tag may close after either."""
    pos = 0
    while True:
        start = text.find("<", pos)
        if start < 0:
            return
        if inside(spans, start) or not TAG_START.match(text, start):
            pos = start + 1
            continue
        pos, quote = start + 1, ""
        while pos < len(text) and (quote or text[pos] != ">"):
            if not quote and text[pos] in "\"'":
                quote = text[pos]
            elif quote and text[pos] == quote:
                quote = ""
            pos += 1
        yield start, pos + 1


def in_tag(text, at, spans):
    """Whether offset `at` of a line lies inside an HTML tag that starts before it: between
    the tag's `<` and its `>`."""
    return any(start < at < end for start, end in tags(text, spans))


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
    """Yield (1-based line number, text, kind, code spans) for the text a reader takes
    as current. An "extra" record carries only the additional reference target.
    Its source line is still processed as usual.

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
    section and no note. A line of a paragraph that follows one ending inside
    an HTML tag is refused when it holds a backtick or a note's marker. The
    spans are the (start, end) offsets of the line that lie inside code spans.
    """
    blocks = markdown_blocks.lines(text)
    refused = markdown_blocks.unsupported(blocks)
    if refused is not None:
        raise CannotRun(f"line {refused.number}: {markdown_blocks.refusal(refused)}")
    extra = {}
    spans, opened, starts, cells, definitions, ahead = inline(blocks, extra)
    section, note, open_tag = None, False, False
    for position, line in enumerate(blocks):
        # A text line in no paragraph stands alone, as code or a block of its own: it is
        # read whole, and no note opens in it.
        alone = line.kind == "text" and line.number not in opened
        # A note lasts no longer than its paragraph: it ends at a blank line and at the
        # start of a paragraph or of a block. The other kinds of line never reach a note.
        if line.number in starts:
            note, open_tag = False, False
        if line.kind == "heading":
            if section is not None and line.level <= section:
                section = None
            if section is None and SUPERSEDED_HEADING.match(line.heading):
                section = line.level
        if line.number in extra:
            yield line.number, extra[line.number], "extra", ()
        if section is not None:
            # A superseded section still defines references for the whole document: a
            # definition in it is read, and nothing else of it.
            if line.number in definitions:
                yield line.number, definitions[line.number], "definition", ()
            continue
        if line.kind == "comment":
            continue
        if line.number in definitions:
            # A link reference definition: GitHub shows nothing of it. Only its target
            # is read, from its label, for the link it defines.
            yield line.number, definitions[line.number], "definition", ()
            continue
        if line.kind == "heading":
            yield line.number, line.text, "heading", ()
            continue
        if line.kind == "fence":
            yield line.number, line.text, "fence", ()
            continue
        kept, rest, at = line.text if alone else "", line.text, 0
        if open_tag and ("`" in line.text or "*(Superseded" in line.text):
            # The tag may close on this line before the backtick or the marker, or after
            # them: the check reads a line at a time and cannot say which.
            raise CannotRun(f"line {line.number}: follows a line of its paragraph that ends "
                            "inside an HTML tag, and holds a backtick or a note's marker; "
                            "write the tag on one line")
        while rest and not alone:
            if note:
                end = rest.find(")*")
                edge = next((start for start in cells.get(line.number, ()) if start > at), None)
                if edge is not None and (end < 0 or end >= edge - at):
                    # The note ends with its cell: each cell of a table row is a paragraph.
                    kept, rest, at, note = kept + " " * (edge - at), rest[edge - at:], edge, False
                    continue
                if end < 0:
                    break  # the note runs on past this line
                kept, rest, at, note = kept + " " * (end + 2), rest[end + 2:], at + end + 2, False
                continue
            start = next((found for found in NOTE.finditer(rest)
                          if opens_note(line, at + found.start(), spans, opened)), None)
            if start is not None and in_tag(line.text, at + start.start(),
                                            spans.get(line.number, ())):
                raise CannotRun(f"line {line.number}: a superseded note's marker inside an HTML "
                                "tag, where this check cannot say whether GitHub shows it; take "
                                "the marker out of the tag")
            if start is None:
                kept, rest = kept + rest, ""
            else:
                kept = kept + rest[:start.start()] + " " * (start.end() - start.start())
                at, rest, note = at + start.end(), rest[start.end():], True
        problem = (None if alone else unreadable_inline(kept, spans.get(line.number, ()))) or broken_link(
            blank_spans(kept, spans.get(line.number, ())))
        if problem is None and line.number in ahead:     # a bracket's look-ahead, after its own
            problem = ahead[line.number]
        if problem is not None:
            raise CannotRun(f"line {line.number}: {problem}")
        open_tag = any(end > len(line.text)
                       for _, end in tags(line.text, spans.get(line.number, ())))
        kind = "table" if line.number in cells else "text"
        yield line.number, kept, kind, spans.get(line.number, ())


def target_of(match):
    """A link's target as GitHub reads it: in angle brackets, even when empty, or else
    without them; a backslash before ASCII punctuation is an escape and goes."""
    target = match.group(1) if match.group(1) is not None else match.group(2)
    return ESCAPE.sub(r"\1", target)


def link_path(target):
    """The local path of a relative link, if any."""
    if SCHEME.match(target):
        return None  # another site
    return unquote(target.split("#")[0].split("?")[0])  # "#…" alone: this page


def citations(lines):
    """Yield (line number, kind, citation) for every rooted path and relative link."""
    extra_line = None
    for number, line, kind, spans in lines:
        if kind == "extra":
            extra_line = number
            path = link_path(line)
            if path:
                yield number, "link", path
            continue
        for match in TOKEN.finditer(line):
            yield number, "path", match.group(1).rstrip(".").rstrip("/")
        if kind == "fence":
            continue  # code: its brackets are not links
        text = blank_spans(line, spans)
        targets = [target_of(match) for match in LINK.finditer(text)]
        # A table row is a sequence of cells. Do not reconstruct a
        # definition by joining them in the column-zero fallback.
        defined = DEFINITION.match(text) if kind != "table" else None
        # A whitespace-only label never names a target. A lone caret's
        # target is supplied separately, leaving the paragraph intact.
        if defined and number != extra_line and not BLANK_LABEL.match(text):
            # The old bare grammar can consume a tab after a backslash.
            # For an actual definition prefer the target before a title.
            if kind == "definition":
                defined = REFERENCE.match(text) or defined
            targets.append(target_of(defined))
        for target in targets:
            path = link_path(target)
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
