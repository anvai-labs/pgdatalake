"""The block structure of a Markdown file, as the repository's checks need it.

The checks that read specs/lakehouse must agree with what GitHub renders. This
module follows CommonMark for the three block kinds they depend on:

* A fenced code block opens on a line indented by at most three spaces that
  starts with at least three backticks or three tildes. A backtick fence's info
  string may not contain a backtick. It closes on a line indented by at most
  three spaces holding a run of the same character, at least as long as the
  opener's, followed only by spaces or tabs. A fence left open runs to the end.
* An ATX heading is a line indented by at most three spaces holding one to six
  `#` characters followed by a space, a tab or the end of the line. An optional
  closing run of `#` characters is not part of its text.
* An HTML comment block opens on a line indented by at most three spaces that
  starts with `<!--`, and ends on the first line, the opener's included, that
  holds `-->`.

Some lines are recognised only so that a check can refuse them, since
reading them as text could hide or expose lines GitHub shows otherwise:
* a line that starts an HTML block other than a comment (CommonMark's block
  types 1 and 3 to 7). A type 7 tag is refused even where CommonMark would read
  it as paragraph text;
* a comment block's closing line with text after its `-->`, which GitHub shows,
  and a comment that starts inside a line of text, which GitHub hides up to
  its closer;
* a setext heading's underline, and an indented or block-quoted line of only
  `=` characters after a paragraph line: inside a list item or a block quote
  it is a setext heading's underline too, and reading it as text would keep a
  paragraph open that GitHub ends. At column zero with no marker it is a lazy
  continuation line instead, and is read as text;
* a line holding a carriage return, which CommonMark reads as a line ending;
* a heading, fence, comment or HTML block that starts indented, or after a
  block-quote or list marker. List items and block quotes are not modelled: a
  block inside one can end where this module does not see it end, so none may
  start there;
* a block quote that does not stand at column 0, on a line of its own: its
  marker is indented, follows a list marker, or has one after it. So a list
  item and a block quote never lie inside one another.

A list item or a block quote holds paragraph text only, and each heading,
fence, comment, HTML block and block quote starts at column 0, on a line that
begins with no marker.
The specs contain none of these.

Only a space or a tab makes a line blank, as in CommonMark.
"""

import re


# The patterns below match the content of a line: what follows its indentation
# and its block-quote or list markers.
OPENER = re.compile(r"(`{3,}|~{3,})(.*)$")
HEADING = re.compile(r"(#{1,6})(?:[ \t]+(.*?))?[ \t]*$")
CLOSING_HASHES = re.compile(r"(?:^|[ \t]+)#+[ \t]*$")
COMMENT = re.compile(r"<!--")
BLOCK_TAGS = (
    "address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|"
    "details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset|h1|"
    "h2|h3|h4|h5|h6|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|"
    "noframes|ol|optgroup|option|p|param|search|section|source|summary|table|tbody|td|tfoot|th|"
    "thead|title|tr|track|ul")
HTML = re.compile(
    r"(?:<(?:script|pre|style|textarea)(?:[\s>]|$)"    # type 1
    r"|<\?|<![A-Za-z]|<!\[CDATA\["                         # types 3 to 5
    r"|</?(?:" + BLOCK_TAGS + r")(?:[\s/>]|$))",            # type 6
    re.IGNORECASE)
# Type 7: one open or closing tag alone on its line. CommonMark lets it start a
# block only outside a paragraph; it is refused everywhere, which is stricter.
LONE_TAG = re.compile(
    r"""(?:<[A-Za-z][A-Za-z0-9-]*(?:\s+[A-Za-z_:][A-Za-z0-9_.:-]*"""
    r"""(?:\s*=\s*(?:[^\s"'=<>`]+|'[^']*'|"[^"]*"))?)*\s*/?>|</[A-Za-z][A-Za-z0-9-]*\s*>)[ \t]*$""")
UNDERLINE = re.compile(r"(?:=+|-+)[ \t]*$")
# A line of only `=` characters: a setext underline wherever a paragraph is
# open. Unlike hyphens it is never a thematic break, and inside a list item
# or a block quote it ends the paragraph as it does at top level. At column
# zero with no marker it is a lazy continuation line instead, which the
# hyphen rule below already leaves as text; indented or quoted, it may be an
# underline, and this module does not track the container that decides, so
# it is refused.
EQUALS = re.compile(r"=+[ \t]*")
# Leading whitespace and block-quote markers in any mix, which an underline
# may follow inside a container.
LEADING = re.compile(r"(?:[ \t]|>)*")
# A list item or a block quote holds its own paragraph: an underline after one
# is a thematic break, not a setext heading.
CONTAINER = re.compile(r"^ {0,3}(?:>|[-+*](?:[ \t]|$)|[0-9]{1,9}[.)](?:[ \t]|$))")
# A block-quote marker, or a list marker with the space that must follow it.
# As CommonMark has it, up to three spaces may stand before a block-quote
# marker that lies inside another, and before a list marker past quote markers.
QUOTE_MARKER = r" {0,3}>[ \t]?"
MARKER = re.compile(QUOTE_MARKER + r"|[-+*][ \t]+|[0-9]{1,9}[.)][ \t]+")
# A list marker, with the space that must follow it.
LIST_MARKER = r"(?:[-+*]|[0-9]{1,9}[.)])[ \t]+"
# A block quote that does not stand at column 0 on a line of its own: its marker
# is indented, follows a list marker, or has one after it. A second marker on the
# line, whatever stands between the two, is a quote inside a quote: refused below.
NESTED_QUOTE = re.compile(r"^[ \t]+>|^ {0,3}(?:" + QUOTE_MARKER + r")+(?: {0,3}" + LIST_MARKER + r")"
                          r"|^ {0,3}(?:" + LIST_MARKER + r")+>")
# A marker with the spaces that follow it: a block-quote marker's are optional,
# a list marker's first one is required.
MARKED = re.compile(r">([ \t]*)|(?:[-+*]|[0-9]{1,9}[.)])([ \t]+)")
# A thematic break: three or more of one character, asterisk, underscore or
# hyphen, with spaces between, and nothing else. A run of hyphens alone that
# follows a paragraph line is a setext underline instead, which is refused.
THEMATIC = re.compile(r"(?:(?:\*[ \t]*){3,}|(?:_[ \t]*){3,}|(?:-[ \t]*){3,})$")
# The start of any list item, and of one that can interrupt a paragraph: a
# bullet, or an ordered item whose number is 1.
ITEM = re.compile(r"(?:[-+*][ \t]+|[0-9]{1,9}[.)][ \t]+)")
INTERRUPTING_ITEM = re.compile(r"(?:[-+*][ \t]+|0*1[.)][ \t]+)")
# The block-quote markers a line begins with: the first may be indented by up
# to three spaces, and each one inside another by up to three more.
QUOTES = re.compile(r" {0,3}>[ \t]?(?:" + QUOTE_MARKER + r")*")
# A list marker with nothing after it.
BARE_MARKER = re.compile(r"(?:[-+*]|[0-9]{1,9}[.)])[ \t]*$")
# A table's delimiter row: cells of hyphens, with optional colons, between pipes.
DELIMITER_ROW = re.compile(r"\|?[ \t]*:?-+:?[ \t]*(?:\|[ \t]*:?-+:?[ \t]*)*\|?[ \t]*")


class Line:
    """One line: its 1-based number, its text and its kind.

    kind is "fence" for a line that opens, closes or lies inside a fenced code
    block, "comment" for a line of an HTML comment block, "heading" for an ATX
    heading (then level and heading hold its level and text), "html" for a line
    that starts any other HTML block, "setext" for a setext heading's
    underline or a line of only `=` after a paragraph line, "cr" for a line
    holding a carriage return, "nested" for a line
    that starts a heading, fence or comment indented or after a block-quote or
    list marker, an HTML block after one, or a block quote that does not stand
    at column 0 on a line of its own, else "text". A comment block's closing
    line with text after its closer is "html".
    """

    __slots__ = ("number", "text", "kind", "level", "heading")

    def __init__(self, number, text, kind, level=0, heading=""):
        self.number, self.text, self.kind = number, text, kind
        self.level, self.heading = level, heading

    def __repr__(self):
        return f"Line({self.number}, {self.kind}, {self.text!r})"


def columns(text):
    """The width of a run of spaces and tabs, a tab ending at the next fourth column."""
    width = 0
    for character in text:
        if character == " ":
            width += 1
        elif character == "\t":
            width += 4 - width % 4
        else:
            break
    return width


def blank(text):
    """Whether a line is blank: only spaces and tabs, as CommonMark has it."""
    return not text.strip(" \t")


def after_closer(text):
    """Whether a line holds text after its first "-->", which GitHub shows."""
    return not blank(text.split("-->", 1)[1])


def unindented(text):
    """The line without its leading spaces, when it has at most three; else None.

    A line indented further, or starting with a tab, is indented code, where
    no block starts.
    """
    if text.startswith("\t"):
        return None
    stripped = text.lstrip(" ")
    return stripped if len(text) - len(stripped) <= 3 else None


def after_markers(text):
    """The content of a line that begins with block-quote or list markers, or None.

    The content follows the markers and the spaces up to them. A line with no
    marker, or whose content is indented as code, gives None.
    """
    rest = unindented(text)
    if rest is None:
        return None
    end = 0
    while True:
        found = MARKER.match(rest, end)
        if not found:
            break
        end = found.end()
    return unindented(rest[end:]) if end else None


def thematic(text):
    """Whether a line's content is a thematic break."""
    content = unindented(text)
    return content is not None and THEMATIC.fullmatch(content) is not None


def list_item(text):
    """Whether a line's content begins a list item, of any number."""
    content = unindented(text)
    return content is not None and ITEM.match(content) is not None


def interrupting_item(text):
    """Whether a line's content begins a list item that interrupts a paragraph."""
    content = unindented(text)
    return content is not None and INTERRUPTING_ITEM.match(content) is not None


def bare_marker(text):
    """Whether a line's content is a list marker with nothing after it."""
    content = unindented(text)
    return content is not None and BARE_MARKER.fullmatch(content) is not None


def after_quotes(text):
    """The content of a line past its block-quote markers, or None.

    None when the line is indented as code, past its markers or altogether:
    then it starts no block. A line with no marker gives its own content.
    """
    rest = unindented(text)
    if rest is None:
        return None
    end = 0
    while True:
        found = re.match(QUOTE_MARKER, rest[end:])
        if not found:
            break
        end += found.end()
    return unindented(rest[end:])


def quote_blank(text):
    """Whether a line holds block-quote markers and then spaces or tabs only: a blank line
    inside the quote, which ends a paragraph as a blank line does, however wide its
    indentation is."""
    rest = unindented(text)
    if rest is None:
        return False
    end = 0
    while True:
        found = re.match(QUOTE_MARKER, rest[end:])
        if not found:
            break
        end += found.end()
    return bool(end) and not rest[end:].strip(" \t")


def quote_prefix(text):
    """The block-quote markers a line begins with, each with the space that may follow."""
    found = QUOTES.match(text)
    return found.group(0) if found else ""


def quote_markers(text):
    """The number of block-quote markers a line begins with; 0 when it begins with none."""
    return quote_prefix(text).count(">")


def code_after_marker(text):
    """Whether a line's content is indented code past its marker.

    Four columns or more beyond the one a marker calls its own make the rest
    of the line code, in a list item or in a block quote. A line that begins
    with no marker cannot be told apart this way, and gives False.
    """
    rest = unindented(text)
    if rest is None:
        return False
    end = 0
    while True:
        found = MARKED.match(rest, end)
        if not found:
            return False
        spaces = found.group(1) if found.group(1) is not None else found.group(2)
        if columns(spaces) - 1 >= 4:            # past the one space a marker calls its own
            return True
        end = found.end()


def delimiter_row(text):
    """Whether a line is a table's delimiter row."""
    content = unindented(text)
    return content is not None and DELIMITER_ROW.fullmatch(content) is not None


def opener(text):
    """Return (character, length) if the line's content opens a fence, else None."""
    match = OPENER.match(text)
    if not match:
        return None
    run, info = match.group(1), match.group(2)
    if run[0] == "`" and "`" in info:
        return None  # a backtick fence's info string may not hold a backtick
    return run[0], len(run)


def closes(text, character, length):
    """Whether the line closes a fence opened with `length` of `character`."""
    content = unindented(text)
    return content is not None and re.fullmatch(
        r"(%s{%d,})[ \t]*" % (re.escape(character), length), content) is not None


def heading(text):
    """Return (level, text) if the line's content is an ATX heading, else None."""
    match = HEADING.match(text)
    if not match:
        return None
    content = CLOSING_HASHES.sub("", match.group(2) or "")
    return len(match.group(1)), content.strip(" \t")


def starts(text):
    """What a line's content starts: "fence", "comment", "heading" or "html"; else None."""
    if opener(text):
        return "fence"
    if COMMENT.match(text):
        return "comment"
    if heading(text):
        return "heading"
    return "html" if HTML.match(text) or LONE_TAG.match(text) else None


def lines(text):
    """Return the Lines of a Markdown text, in order."""
    result, fence, comment, paragraph = [], None, False, []

    def add(line, opens):
        result.append(line)
        paragraph.append(opens)           # whether a paragraph stands open after this line

    for number, line in enumerate(text.split("\n"), 1):
        if "\r" in line:
            add(Line(number, line, "cr"), False)
            continue
        if fence:
            add(Line(number, line, "fence"), False)
            if closes(line, *fence):
                fence = None
            continue
        if comment:
            comment = "-->" not in line
            add(Line(number, line, "comment" if comment or not after_closer(line) else "html"),
                False)
            continue
        content = unindented(line)
        found = starts(content) if content is not None else None
        inside = after_markers(line)
        if NESTED_QUOTE.match(line) or quote_markers(line) > 1:
            kind = "nested"                    # a quote inside a list item or another quote, or the reverse
        elif found == "html":
            kind = "html"                      # wherever it stands in the first four columns
        elif inside is not None and starts(inside):
            kind = "nested"                    # after a block-quote or list marker
        elif found and content != line:
            kind = "nested"                    # indented by one to three spaces
        elif found:
            kind = found                       # at column zero
        elif content is not None and "<!--" in content:
            kind = "html"                      # a comment inside a line of text
        else:
            kind = None
        if kind in ("html", "nested"):
            add(Line(number, line, kind), False)
            continue
        if kind == "fence":
            fence = opener(content)
            add(Line(number, line, "fence"), False)
            continue
        if kind == "comment":
            comment = "-->" not in line  # "<!-->" and "<!--->" end where they open
            add(Line(number, line, "comment" if comment or not after_closer(line) else "html"),
                False)
            continue
        if kind == "heading":
            add(Line(number, line, "heading", *heading(content)), False)
            continue
        in_paragraph = paragraph[-1] if paragraph else False
        # An indented or block-quoted line of only `=` after a paragraph line is a setext
        # heading's underline inside a list item or a block quote as well.
        if (in_paragraph and EQUALS.fullmatch(line[LEADING.match(line).end():])
                and (line[:1] in (" ", "\t") or quote_prefix(line))):
            add(Line(number, line, "setext"), False)
            continue
        # Another setext heading's underline follows a paragraph line: a line of paragraph
        # text, or one that continues such a paragraph lazily. It does not follow indented
        # code, which starts only where no paragraph stands open, nor a thematic break.
        previous = result[-1] if result else None
        if in_paragraph and UNDERLINE.match(content or "") and not CONTAINER.match(previous.text):
            add(Line(number, line, "setext"), False)
            continue
        # A blank line opens no paragraph. A line indented four columns, or beginning with a
        # tab, opens one only where a paragraph already stands open, which it then continues;
        # elsewhere it is code. A thematic break opens none.
        opens = (not blank(line) and not quote_blank(line)
                 and not (content is not None and thematic(content))
                 and (in_paragraph or content is not None))
        add(Line(number, line, "text"), opens)
    return result


REFUSED = ("html", "setext", "cr", "nested")


def unsupported(lines_):
    """Return the first Line a check must refuse to read, or None."""
    return next((line for line in lines_ if line.kind in REFUSED), None)


def refusal(line):
    """Why a refused line cannot be read, and what to write instead."""
    if line.kind == "nested":
        return ("starts a heading, code fence, HTML block, comment or block quote indented or "
                "after a list or block-quote marker; start each at column 0 on a line of its own")
    return ("holds raw HTML, a setext heading or a carriage return; write Markdown with ATX "
            "headings and LF line endings")
