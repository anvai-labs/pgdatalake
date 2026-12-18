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

Two more block kinds are recognised only so that a check can refuse them,
since reading them as text could hide or expose lines GitHub shows otherwise:
an HTML block other than a comment (CommonMark's block types 1 and 3 to 7) and
a setext heading's underline. The specs contain neither.

Container blocks (block quotes and list items) are not modelled: a fence or a
heading inside one is read as if it stood alone. A check that must not depend
on that refuses such shapes where it reads them.
"""

import re


OPENER = re.compile(r"^( {0,3})(`{3,}|~{3,})(.*)$")
HEADING = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+(.*?))?[ \t]*$")
CLOSING_HASHES = re.compile(r"(?:^|[ \t]+)#+[ \t]*$")
COMMENT = re.compile(r"^ {0,3}<!--")
BLOCK_TAGS = (
    "address|article|aside|base|basefont|blockquote|body|caption|center|col|colgroup|dd|"
    "details|dialog|dir|div|dl|dt|fieldset|figcaption|figure|footer|form|frame|frameset|h1|"
    "h2|h3|h4|h5|h6|head|header|hr|html|iframe|legend|li|link|main|menu|menuitem|nav|"
    "noframes|ol|optgroup|option|p|param|search|section|summary|table|tbody|td|tfoot|th|"
    "thead|title|tr|track|ul")
HTML = re.compile(
    r"^ {0,3}(?:<(?:script|pre|style|textarea)(?:[\s>]|$)"    # type 1
    r"|<\?|<![A-Za-z]|<!\[CDATA\["                         # types 3 to 5
    r"|</?(?:" + BLOCK_TAGS + r")(?:[\s/>]|$))",            # type 6
    re.IGNORECASE)
# Type 7, a tag alone on its line, cannot interrupt a paragraph.
LONE_TAG = re.compile(r"^ {0,3}</?[A-Za-z][A-Za-z0-9-]*(?:\s+[^<>]*)?/?>[ \t]*$")
UNDERLINE = re.compile(r"^ {0,3}(?:=+|-+)[ \t]*$")
# A list item or a block quote holds its own paragraph: an underline after one
# is a thematic break, not a setext heading.
CONTAINER = re.compile(r"^ {0,3}(?:>|[-+*](?:[ \t]|$)|[0-9]{1,9}[.)](?:[ \t]|$))")


class Line:
    """One line: its 1-based number, its text and its kind.

    kind is "fence" for a line that opens, closes or lies inside a fenced code
    block, "comment" for a line of an HTML comment block, "heading" for an ATX
    heading (then level and heading hold its level and text), "html" for a line
    that starts any other HTML block, "setext" for a setext heading's
    underline, else "text".
    """

    __slots__ = ("number", "text", "kind", "level", "heading")

    def __init__(self, number, text, kind, level=0, heading=""):
        self.number, self.text, self.kind = number, text, kind
        self.level, self.heading = level, heading

    def __repr__(self):
        return f"Line({self.number}, {self.kind}, {self.text!r})"


def opener(text):
    """Return (character, length) if the line opens a fenced code block, else None."""
    match = OPENER.match(text)
    if not match:
        return None
    run, info = match.group(2), match.group(3)
    if run[0] == "`" and "`" in info:
        return None  # a backtick fence's info string may not hold a backtick
    return run[0], len(run)


def closes(text, character, length):
    """Whether the line closes a fence opened with `length` of `character`."""
    match = re.match(r"^ {0,3}(%s{%d,})[ \t]*$" % (re.escape(character), length), text)
    return match is not None


def heading(text):
    """Return (level, text) if the line is an ATX heading, else None."""
    match = HEADING.match(text)
    if not match:
        return None
    content = CLOSING_HASHES.sub("", match.group(2) or "")
    return len(match.group(1)), content.strip()


def lines(text):
    """Return the Lines of a Markdown text, in order."""
    result, fence, comment = [], None, False
    for number, line in enumerate(text.split("\n"), 1):
        if fence:
            result.append(Line(number, line, "fence"))
            if closes(line, *fence):
                fence = None
            continue
        if comment:
            result.append(Line(number, line, "comment"))
            comment = "-->" not in line
            continue
        opened = opener(line)
        if opened:
            fence = opened
            result.append(Line(number, line, "fence"))
            continue
        if COMMENT.match(line):
            result.append(Line(number, line, "comment"))
            comment = "-->" not in line  # "<!-->" and "<!--->" end where they open
            continue
        found = heading(line)
        if found:
            result.append(Line(number, line, "heading", *found))
            continue
        previous = result[-1] if result else None
        in_paragraph = previous is not None and previous.kind == "text" and previous.text.strip()
        if HTML.match(line) or (LONE_TAG.match(line) and not in_paragraph):
            result.append(Line(number, line, "html"))
            continue
        if UNDERLINE.match(line) and in_paragraph and not CONTAINER.match(previous.text):
            result.append(Line(number, line, "setext"))
            continue
        result.append(Line(number, line, "text"))
    return result


def unsupported(lines_):
    """Return the first Line a check must refuse to read: an HTML or a setext line."""
    return next((line for line in lines_ if line.kind in ("html", "setext")), None)
