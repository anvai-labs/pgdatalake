"""Development inputs from #449. Stream documents in reproducible order."""

from itertools import product
import re


def document(lines, context=('', '')):
    before, prefix = context
    return '# T\n\n' + before + '\n'.join(prefix + line.replace('\n', '\n' + prefix) for line in lines) + '\n'


def brackets():
    # The original walk visits both separators even on the last piece,
    # where either yields a trailing space. Keep that multiplicity.
    contexts = [('', ''), ('## Superseded\n\n[s `b` c `d\n\n## Current\n\n', ''), ('- item\n', '  ')]
    alphabets = [
        (4, ['[', '![', ']', 'x', '`', '``', '`c`', '[b](gone.md)', 'src/gone/p.c', '\\`']),
        (5, ['[', '`', '``', '[b](gone.md)', '`c`']),
        (5, ['[', ']', '`', '[b](gone.md)', '`c`', 'x']),
        (5, ['![', '`', '``', '```', '[b](gone.md)', '`c`']),
    ]
    for length, pieces in alphabets:
        for context, n in product(contexts, range(1, length + 1)):
            for group in product(product(pieces, (' ', '\n')), repeat=n):
                body = ''.join(piece + sep for piece, sep in group)
                yield document((body[:-1] + ' ').split('\n'), context)


def tables():
    HEADERS = ["`|", "|`", "a |", "| a", "a|b|", "a", "a\\|", "|", "||", "h | k", "`x` |", ""]
    DELIMITERS = ["---|", "|---", "---", "-|-", ":-:|", ":-:", "-|-|", "|-|-"]
    ROWS = ["[l](gone.md)|", "|[l](gone.md)", "`", "|`", "[l](gone.md) `", "a | b", "src/gone/p.c |", "",
            "| src/gone/p.c"]
    # (lines before the table, a prefix on each of its lines): at the top level, after a paragraph line
    # that opens a code span, inside a list item, and under a block-quote marker.
    CONTEXTS = [("", ""), ("word `\n", ""), ("- item\n", "  "), ("", "> ")]
    for ctx, head, sep, one, two in product(CONTEXTS, HEADERS, DELIMITERS, ROWS, ROWS + [None]):
        yield document([head, sep, one] + ([] if two is None else [two]), ctx)


def definitions():
    LABELS = ["r", "a b", "a`b", "a`[b", "a[b", "a[b]c", "a [b] c", "a\\]b", "a\\]b`", "`a`", "![i](x.png)", "<b>",
              "x`y<b>[r", "a](b", "\\[a", "^1", "a[b](x)c", "]( ", "a][", "", "r][", "a\\[b"]
    TARGETS = [": x", ": x `", ": <x y> 't'", ": `t`", ": x`", ":", "", " : x"]
    NEXT = ["`x [y](gone.md) `", "[y](gone.md) `", "`M``(t)'![i](gone4.md)![\nword[x](gone.md)\\]``a``word",
            "[y](gone.md)", "` [y](gone.md) ` z `", "x ` [y](gone.md) `", "`x\n[y](gone.md) `", ""]
    CONTEXTS = [("", ""), ("word\n", ""), ("- item\n", "  "), ("", "> ")]
    for ctx, label, target, one, two in product(CONTEXTS, LABELS, TARGETS, NEXT, NEXT + [None]):
        first = '[' + label + ']' + target
        yield document([first, one] + ([] if two is None else [two]), ctx)


def items():
    L = "[l](gone.md)"
    OUTER = ["- a", "  - a", "   - a", " 10. a", "10. a", "- - x", "  *   - item", "-      - item", "  10.  - item", "  * 10. x", "- - - x"]
    INNER = [None, "- b", " - b", "  - b", "   - b", "    - b", "  1. b", "  10. b", "     - b", "  -      - item"]
    LAZY = ["1. QQ `a", "9. QQ `a", "- QQ `a", "10. QQ `a", "QQ `a", "```", "# h", "---", "1) QQ `a", "* QQ `a"]
    TAILS = [["[y](#a) %s b`" % L], ["b` %s" % L], ["", "%s" % L]]
    for outer, inner, n, lazy, tail in product(OUTER, INNER, range(10), LAZY, TAILS):
        yield document([outer] + ([inner] if inner else []) + [' ' * n + lazy] + tail)


def lazy():
    L = "[l](gone.md)"
    INDENTS = ["\t", " \t", "  \t", "   \t", "\t\t", " \t ", "    ", "     ", "   ", "  ", "", " \t\t"]
    SECONDS = ["```", "~~~", "# h", "## h", "---", "***", "<!-- c", "<div>", "> q", "- x", "1. x", "10. x", "text", "x `", "[y](#a) `", "<!-- c `x -->"]
    FIRSTS = ["  10. word `a", "   * 10. word `a", "  *   - item `a", "- word `a", "  - word `a", "10. word `a", "  10.  - item `a", "*   - item `a"]
    TAILS = [["word %s `" % L], ["%s" % L], ["text", "%s" % L], ["", "%s" % L]]
    for first, ind, second, tail in product(FIRSTS, INDENTS, SECONDS, TAILS):
        yield document([first, ind + second] + tail)


def pipes():
    L = "[l](gone.md)"
    HEADERS = ["| a | b |", "| a | b | c |", "a | b | c", "a | b", "| `a | %s | b ` |" % L, "| a ` | %s | b ` |" % L,
               "| `a %s b` | c |" % L, "| a | %s |" % L, "| `a | b ` | %s |" % L]
    DELIMITERS = ["|---|---|", "|---|---|---|", "---|---", "--- | ---", "-|---|", "- | --- |", "---|---|", ":-|:-:", "|---|", "- |-|-|", "-     |---|---|", "- |-|-"]
    ROWS = ["| %s | y |" % L, "| x | %s | z |" % L, "x | %s" % L, "| x | y | %s |" % L]
    for head, sep, row, pre, ind in product(HEADERS, DELIMITERS, ROWS, [[], ['word']], ['', '  ', '       ']):
        yield document(pre + [ind + head, ind + sep, ind + row])


def quotes():
    for depth in (2, 3, 4):
        for m in range(0, depth):
            for ind in (0, 1, 2, 3, 4, 5, 7):
                for content in ("text", "1. x", "2. x", "- x", "```", "# h", "---", "> q", "<div>", "<!-- c", "a `b"):
                    first = ">" * depth + " `a [l](gone0.md)"
                    if m == 0:
                        second = " " * ind + content
                    else:
                        second = ("> " * (m - 1)) + ">" + " " * ind + content
                    third = "[l](gone1.md) `"
                    yield "\n".join(["# T", "", first, second, third]) + "\n"


MATRICES = (brackets, tables, definitions, items, lazy, pipes, quotes)


def bracket_mix(rng, count):
    TOKENS = [
        "[a](", "]((", "[", "]", "[[", "]]", "[a]", "[b]", "![", "![i](", "gone.md",
        "gone2.md", "gone(1).md", "(gone3.md)", "<gone4.md>", "[r]:", "[x][r]", "[x][]",
        '"t"', "'t'", "(t)", "(", ")", "\\[", "\\]", "\\(", "\\)", "word", " ",
        "`", "`x`", "``", "<b>", "</b>", "<", ">", "src/gone9.c", "\t",
    ]


    def line():
        return "".join(rng.choice(TOKENS) for _ in range(rng.randint(1, 6)))

    for n in range(count):
        parts = []
        for _ in range(rng.randint(1, 3)):
            parts.append("\n".join(line() for _ in range(rng.randint(1, 3))))
            if rng.random() < 0.5:
                parts.append("")
        yield "# T\n\n" + "\n".join(parts) + "\n"


def multiline(rng, count):
    TOKENS = [
        "[a](", "![i](", "[b][r]", "](", "](<", "<>", ">", "<", "gone.md", "gone`x.md",
        "gone>a.md", "gone<a.md", '"t', "'", "(", ")", "`", "``", "\\", "\\)", "\\(",
        " ", "  ", "word", "src/gone1.c",
        "[r]:", '"t`x"', "'t", "(t", 't")', 't"))', "`x", "x`", '<a b="', '">',
    ]


    def line():
        return "".join(rng.choice(TOKENS) for _ in range(rng.randint(1, 7)))

    for n in range(count):
        parts = [line() for _ in range(rng.randint(1, 4))]
        yield "# T\n\n" + "\n".join(parts) + "\n"


def soup(rng, count):
    TOKENS = [
        "[a](", "![i](", "[b][r]", "[x][r]", "[x][]", "](", "](<", "[", "]", "[[", "]]", "![", "\\[", "\\]",
        "<>", ">", "<", "<gone4.md>", "gone.md", "gone`x.md", "gone>a.md", "gone<a.md", "gone(1).md",
        '"t', "'", '"t"', "'t'", "(t", "(t)", 't")', " (t (x))", "\\(", "\\)", "\\", '"t`x"', "``", "`", "`x`", "`x", "x`",
        " ", "  ", "word", "src/gone1.c", "[r]:", "[r]: gone.md", "<a b=\"", "<b>", "</b>", "\t",
    ]


    def line():
        return "".join(rng.choice(TOKENS) for _ in range(rng.randint(1, 6)))

    for n in range(count):
        parts = [line() for _ in range(rng.randint(1, 4))]
        yield "# T\n\n" + "\n".join(parts) + "\n"


def links(rng, count):
    ALPHA = list("abc.go-()<>\\\"' `") + ["\\(", "\\)", "\\\\", "\\>", '\\"', "\\'", "((", "))", "<", ">"]
    TITLES = ['', ' "t"', " 't'", ' (t)', ' "t \\"x"', " 't \\'x'", ' "t > x"', ' (t (x))', ' "t\\\\"x"']


    def target():
        body = "".join(rng.choice(ALPHA) for _ in range(rng.randint(0, 6)))
        shape = rng.choice(["bare", "angle", "empty"])
        return body if shape == "bare" else "<%s>" % body if shape == "angle" else "<>"


    def link():
        return "[l](%s%s)" % (target(), rng.choice(TITLES)) if rng.random() < 0.7 else "word"

    for n in range(count):
        parts = [" ".join(link() for _ in range(rng.randint(1, 4))) for _ in range(rng.randint(1, 3))]
        yield "# T\n\n" + "\n".join(parts) + "\n"


def targets(rng, count):
    PIECES = ["gone", "x", "((", "))", "(", ")", "\\(", "\\)", "(", "()", ".md", "_", "-", "(", "\\\\", ")", "(x)", ")",
              # A bare target may hold `>` and `<` after its first character; a backtick in one is refused.
              ">", "<", "a>b", "'c", 'd"e', "g`h", "<i>", "j<k>l"]
    TITLES = ["", ' "t"', " 't'", " (t)", ' "t (x)"', ' "a\\\"b"', " (t", ""]

    for n in range(count):
        body = "".join(rng.choice(PIECES) for _ in range(rng.randint(1, 9)))
        braced = rng.random() < 0.2
        target = ("<" + body.replace("(", "").replace(")", "") + ">") if braced else body
        link = rng.choice(["[x]", "[x][r]", "![x]"]) + ("(" if not rng.random() < 0.1 else "( ") + target + rng.choice(TITLES) + ")"
        if rng.random() < 0.3:
            link = "[r]: " + target + rng.choice(TITLES) + "\n\n[x][r]"
        yield "# T\n\n" + link + "\n"


def cache(rng, count):
    for n in range(count):
        tokens = ["word"]
        for _ in range(rng.randint(2, 12)):
            kind = rng.random()
            if kind < 0.45:
                tokens.append("`" * rng.randint(1, 4))
            elif kind < 0.75:
                tokens.append("[x](gone%d.md)" % n)
            else:
                tokens.append(rng.choice(["a", "b c", "M", "``a ` M``", "`a M`", "\\``", "\\```", "\\`",
                                          "\\\\`", "x \\`` y", "``a \\``` b"]))
        lines, line = [], []
        for token in tokens:
            line.append(token)
            if rng.random() < 0.25:
                lines.append(" ".join(line)); line = []
        lines.append(" ".join(line))
        yield "\n".join(["# T", ""] + lines) + "\n"


def sections(rng, count):
    HEADINGS = ["Superseded", "9. Superseded · 2026-12-13", "Superseded notes", "Superseded: old plan",
                "superseded", "Current", "Plan", "Partly superseded", "Superseded ##"]
    for n in range(count):
        lines = ["# T"]
        for _ in range(rng.randint(3, 12)):
            r = rng.random()
            if r < 0.3:
                lines += ["", "#" * rng.randint(1, 5) + " " + rng.choice(HEADINGS)]
            elif r < 0.38:
                lines += ["", "```", "## Superseded", "src/gone/ZZZ%d.c" % n, "```"]
            elif r < 0.45:
                lines += ["", "> ## Superseded", "> src/gone/ZZZ%d.c" % n]
            elif r < 0.52:
                lines += ["", "<!-- src/gone/ZZZ%d.c -->" % n]
            elif r < 0.68:
                lines += ["", "Text with src/gone/ZZZ%d.c here." % n]
            elif r < 0.8:
                lines += ["", "See [x](gone%d.md) now." % n]
            else:
                lines += ["", "words only"]
        yield "\n".join(lines) + "\n"


def structure(rng, count):
    INDENTS = [""] * 25 + [" "] * 5 + ["  "] * 5 + ["   "] * 4 + ["    "] * 4 + ["     "] * 3 + ["      "] * 2 + ["       "] * 2 + ["\t"]
    # A nested quote marker may stand up to three columns past the one before it (PR #434, after round 2).
    QUOTES = [""] * 39 + ["> "] * 7 + [">> "] * 2 + [">"] + ["> > "] + [">  "] + [">>"] * 2 \
        + [">  > ", ">   > ", ">    > ", ">     > ", "> >  > ", "  >  > ", ">>  > ", ">  >> "]
    MARKERS = [""] * 33 + ["- "] * 5 + ["* "] * 2 + ["+ "] * 2 + ["1. "] * 2 + ["2. "] * 2 + ["10. "] * 2 + ["01. "] + ["-  "] + ["1) "] \
        + ["-     "] * 2 + ["3) "] + ["001. "] + ["- "] * 2
    # Several list markers on a first line (round 2 of PR #434's review).
    MARKERS += ["- 2. ", "* 10. ", "1. - ", "- - ", " + 1. ", "2) * 10. ", "- - - "]
    # Two markers with a wider gap between them, or five spaces after one (PR #434, after round 2).
    MARKERS += ["-   - ", "  *   - ", " -    1. ", "10.   - ", "-     ", "-     - ", "  -      - ", "- -     ",
                "  10.  - ", "*   - ", "  -     ", " 1.    - "]
    BACKTICKS = ["`", "``", "```"]
    for n in range(count):
        lines, k = ["# T", ""], 0
        for _ in range(rng.randint(2, 9)):
            if rng.random() < 0.25:
                lines.append("")
            link = "[x](gone%d_%d.md)" % (n, k)
            if rng.random() < 0.05:
                link = "[x](gone((ne))%d_%d.md)" % (n, k)     # nested parentheses in the target
            k += 1
            r = rng.random()
            if r < 0.20:
                content = rng.choice(["word", "a b", "M", "x y z"])
            elif r < 0.32:
                content = rng.choice(BACKTICKS)
            elif r < 0.40:
                content = rng.choice(["``a ` M`` b", "`a M` b", "``a ` " + link + "` b`", "`a " + link + " M` b"])
            elif r < 0.54:
                content = link
            elif r < 0.65:
                content = "---"
            elif r < 0.69:
                content = "==="
            elif r < 0.71:
                content = "***"
            elif r < 0.74:
                content = "# h"
            elif r < 0.78:
                content = "```"
            elif r < 0.79:
                content = "~~~"
            elif r < 0.81:
                content = "<!-- c"
            elif r < 0.83:
                content = "-->"
            elif r < 0.86:
                content = "| a | b |"
            elif r < 0.89:
                content = "|---|---|"
            elif r < 0.92:
                content = "| %s | y |" % link
            elif r < 0.97:
                content = "word %s ` word" % link
            elif r < 0.975:
                content = "[r]: gone%d.md" % n
            elif r < 0.985:
                content = "[r]:"
            elif r < 0.993:
                content = "[l][r] " + link
            else:
                content = "` " + link
            if rng.random() < 0.07:
                # Inline shapes GitHub reads apart from code spans, or that end a span at a cell.
                content = rng.choice([
                    "| a ` | %s | b ` |" % link, "| `a %s b` | c |" % link, "| `a | b` | %s `" % link,
                    "| a | ` %s ` | b |" % link, "| a ` %s | b ` |" % link,
                    '<i title="`"> %s `' % link, "<http://x.org/`> %s `" % link,
                    "x ` \\\\` %s `" % link, "x \\\\` %s `" % link, "x \\` %s `" % link,
                    "``a \\\\` %s`` b" % link, "<!-- c `x --> %s `" % link, "[a](x`) %s `" % link,
                    "a ` | b` %s ` c" % link, "| h | k |\n|---|---|\n| a ` %s | b ` |" % link,
                    # An escape before a backtick run: one backtick is escaped, the rest is a run.
                    "a \\`` b ` %s ` d" % link, "x \\``` %s `` y" % link, "``a \\``` %s" % link,
                    "a \\\\`` b ` %s ` d" % link, "a \\` b ` %s ` d" % link, "`a \\`` %s" % link,
                    "a \\\\\\` b ` %s ` d" % link, "x \\`` %s`` y" % link])
            lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS) + content)
        yield "\n".join(lines) + "\n"


def paths(rng, count):
    INDENTS = [""] * 25 + [" "] * 5 + ["  "] * 5 + ["   "] * 4 + ["    "] * 4 + ["     "] * 3 + ["      "] * 2 + ["       "] * 2 + ["\t"]
    # A nested quote marker may stand up to three columns past the one before it (PR #434, after round 2).
    QUOTES = [""] * 39 + ["> "] * 7 + [">> "] * 2 + [">"] + ["> > "] + [">  "] + [">>"] * 2 \
        + [">  > ", ">   > ", ">    > ", ">     > ", "> >  > ", "  >  > ", ">>  > ", ">  >> "]
    MARKERS = [""] * 33 + ["- "] * 5 + ["* "] * 2 + ["+ "] * 2 + ["1. "] * 2 + ["2. "] * 2 + ["10. "] * 2 + ["01. "] + ["-  "] + ["1) "] \
        + ["-     "] * 2 + ["3) "] + ["001. "] + ["- "] * 2
    # Several list markers on a first line (round 2 of PR #434's review).
    MARKERS += ["- 2. ", "* 10. ", "1. - ", "- - ", " + 1. ", "2) * 10. ", "- - - "]
    # Two markers with a wider gap between them, or five spaces after one (PR #434, after round 2).
    MARKERS += ["-   - ", "  *   - ", " -    1. ", "10.   - ", "-     ", "-     - ", "  -      - ", "- -     ",
                "  10.  - ", "*   - ", "  -     ", " 1.    - "]
    BACKTICKS = ["`", "``", "```"]
    for n in range(count):
        lines, k = ["# T", ""], 0
        for _ in range(rng.randint(2, 9)):
            if rng.random() < 0.25:
                lines.append("")
            link = "src/gone/ZZZ%d_%d.c" % (n, k)
            k += 1
            r = rng.random()
            if r < 0.20:
                content = rng.choice(["word", "a b", "M", "x y z"])
            elif r < 0.32:
                content = rng.choice(BACKTICKS)
            elif r < 0.40:
                content = rng.choice(["``a ` M`` b", "`a M` b", "``a ` " + link + "` b`", "`a " + link + " M` b"])
            elif r < 0.54:
                content = link
            elif r < 0.65:
                content = "---"
            elif r < 0.69:
                content = "==="
            elif r < 0.71:
                content = "***"
            elif r < 0.74:
                content = "# h"
            elif r < 0.78:
                content = "```"
            elif r < 0.79:
                content = "~~~"
            elif r < 0.81:
                content = "<!-- c"
            elif r < 0.83:
                content = "-->"
            elif r < 0.86:
                content = "| a | b |"
            elif r < 0.89:
                content = "|---|---|"
            elif r < 0.92:
                content = "| %s | y |" % link
            elif r < 0.97:
                content = "word %s ` word" % link
            elif r < 0.975:
                content = "[r]: gone%d.md" % n
            elif r < 0.985:
                content = "[r]:"
            elif r < 0.993:
                content = "[l][r] " + link
            else:
                content = "` " + link
            if rng.random() < 0.07:
                # Inline shapes GitHub reads apart from code spans, or that end a span at a cell.
                content = rng.choice([
                    "| a ` | %s | b ` |" % link, "| `a %s b` | c |" % link, "| `a | b` | %s `" % link,
                    "| a | ` %s ` | b |" % link, "| a ` %s | b ` |" % link,
                    '<i title="`"> %s `' % link, "<http://x.org/`> %s `" % link,
                    "x ` \\\\` %s `" % link, "x \\\\` %s `" % link, "x \\` %s `" % link,
                    "``a \\\\` %s`` b" % link, "<!-- c `x --> %s `" % link, "[a](x`) %s `" % link,
                    "a ` | b` %s ` c" % link, "| h | k |\n|---|---|\n| a ` %s | b ` |" % link])
            lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS) + content)
        yield "\n".join(lines) + "\n"


def notes(rng, count):
    NOTE = "*(Superseded 2026-12-17: x"
    INDENTS = [""] * 25 + [" "] * 5 + ["  "] * 5 + ["   "] * 4 + ["    "] * 4 + ["     "] * 3 + ["      "] * 2 + ["       "] * 2
    # A nested quote marker may stand up to three columns past the one before it (PR #434, after round 2).
    QUOTES = [""] * 39 + ["> "] * 7 + [">> "] * 2 + [">"] + ["> > "] + [">  "] + [">>"] * 2 \
        + [">  > ", ">   > ", ">    > ", ">     > ", "> >  > ", "  >  > ", ">>  > ", ">  >> "]
    MARKERS = [""] * 40 + ["- "] * 5 + ["* "] * 2 + ["+ "] * 2 + ["1. "] * 2 + ["2. "] * 2 + ["10. "] * 2 + ["01. "] + ["1) "]
    # Two markers with a wider gap between them, or five spaces after one (PR #434, after round 2).
    MARKERS += ["-   - ", "  *   - ", " -    1. ", "10.   - ", "-     ", "-     - ", "  -      - ", "- -     ",
                "  10.  - ", "*   - ", "  -     ", " 1.    - "]
    for n in range(count):
        lines, where = ["# T", ""], rng.randint(2, 9)
        table = rng.random() < 0.2 and where >= 4     # the marker opens in a cell of a table row
        # A tag that starts on the line before the marker's and holds the marker in an attribute.
        two = not table and where >= 4 and rng.random() < 0.08
        pair = (rng.choice(INDENTS) + rng.choice(QUOTES), rng.choice(MARKERS)) if two else None
        for i in range(2, 10):
            if i == where:
                if table:
                    # Three cells: the one the marker opens in, and two after it on the same line.
                    lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + "| " + NOTE
                                 + " src/gone/ZZZ%d.c | y src/gone/ZZZ%d.c | z src/gone/ZZZ%d.c |"
                                 % (i, i + 100, i + 200))
                elif two:
                    lines.append(pair[0] + " " * len(pair[1]) + NOTE + '\"> t src/gone/ZZZ%d.c' % i)
                elif rng.random() < 0.1:
                    # The marker inside an HTML tag's attribute: shown only as markup, so no note.
                    lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS)
                                 + rng.choice(['<img alt="', '<span title="x ', '<b title="y']) + NOTE + '"> t src/gone/ZZZ%d.c' % i)
                elif rng.random() < 0.25:
                    # The marker mid-line, after a code span's opener or an escaped backtick run:
                    # inside the span it opens no note.
                    lead = rng.choice(["word ` mid ", "word \\`` mid ", "word \\` mid ", "word `` mid "])
                    tail = rng.choice([" x ` end", " x `` end", " x ` ` end", " x end"])
                    lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS) + lead + NOTE + tail
                                 + " src/gone/ZZZ%d.c" % i)
                else:
                    lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS) + NOTE + " src/gone/ZZZ%d.c" % i)
                continue
            if two and i == where - 1:
                lines.append(pair[0] + pair[1] + rng.choice(['<i title="', "<i title='"]))
                continue
            if table and i == where - 2:
                lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + "| h | k |")
                continue
            if table and i == where - 1:
                lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + "|---|---|")
                continue
            r = rng.random()
            if r < 0.22:
                lines.append("")
                continue
            path = " src/gone/ZZZ%d.c" % i
            r = rng.random()
            if r < 0.34:
                content = "word" + path
            elif r < 0.46:
                content = "`" * rng.randint(1, 3)
            elif r < 0.54:
                content = "``a ` M`` b" + path
            elif r < 0.62:
                content = "`a M` b" + path
            elif r < 0.66:
                content = "---"
            elif r < 0.70:
                content = "==="
            elif r < 0.72:
                content = "***"
            elif r < 0.76:
                content = "```"
            elif r < 0.79:
                content = "<!-- c"
            elif r < 0.82:
                content = "-->"
            elif r < 0.86:
                content = "| a | b |"
            elif r < 0.89:
                content = "|---|---|"
            elif r < 0.93:
                content = "| x | y" + path + " |"
            elif r < 0.97:
                content = "word [x](#y)" + path + " ` word"
            else:
                content = "` " + "word" + path
            lines.append(rng.choice(INDENTS) + rng.choice(QUOTES) + rng.choice(MARKERS) + content)
        yield "\n".join(lines) + "\n"


def gaps(rng, count):
    NOTE = "*(Superseded 2026-12-17: x"
    FIRSTS = ["- a", "* a", "+ a", "1. a", "10. a", "999. a"] + [
        "%s%s%s- item" % (" " * rng.randint(0, 2), m, " " * gap)
        for m in ("- ", "* ", "10. ", "1) ") for gap in (0, 1, 2, 3, 4, 5, 6, 8)] + [
        "- - - x", "- -     x", "-     -     - x", "  * 10. x", "-  2. - x", "-     1. item",
        "-    ", "-     ", "-\t- x", "  -     - x", " 1.    - x"] + [
        "> " + first for first in ("- item", "-    - item", "-     - item", "-     ", "  -      - x")] + [
        "> > -     - item", "  -     ", "  -     - x", "   -     - x", "-      -    - x", "1.     2.  x",
        "10.          - item", "01.     - item", "- -", "-     -", "  -      ", "-  -  -  x", "-     a"]
    # Lines that carry a marker of their own after such an item.
    LED = ["- %s", "  - %s", "> %s", "  > %s", "1. %s", "    - %s", "%s"]
    LINK, PATH = "[l](gone{n}.md)", "src/gone/x{n}.c"          # n: the line's number, so each is found
    QUOTES = ([""] * 39 + ["> "] * 7 + [">> "] * 2 + [">"] + ["> > "] + [">  "] + [">>"] * 2
            + [">  > ", ">   > ", ">    > ", ">     > ", "> >  > ", "  >  > ", ">>  > ", ">  >> "])
    CONTENT = ["text", "text `a", LINK + " b`", LINK, "code", NOTE, NOTE + " " + PATH,
               PATH, "word " + LINK + " `", "`a " + LINK, "", "", "text", "text"]
    for _ in range(count):
        lines = ["# T", ""]
        for _ in range(rng.randint(2, 6)):
            r = rng.random()
            quotes = rng.choice(QUOTES)
            if r < 0.3:
                lines.append(quotes + rng.choice(FIRSTS))
            elif r < 0.4:
                lines.append(rng.choice(QUOTES[:40]) if quotes else "")
            else:
                piece = rng.choice(CONTENT).format(n=len(lines) + 1)
                if piece and "%s" not in piece and rng.random() < 0.15:
                    piece = rng.choice(LED) % piece
                lines.append(quotes + " " * rng.randint(0, 9) + piece)
        yield "\n".join(lines) + "\n"


def tags(rng, count):
    def ticks():
        return "`" * rng.randint(1, 3)


    def W(times, *pieces):
        """Each piece `times` over: a line that stays readable is worth more here than one refused."""
        return [piece for piece in pieces for _ in range(times)]


    # Refused shapes carry weight one, so that most lines are read and their links compared.
    PIECES = W(6,
               "<i>", "</i>", "<b class=x>", "<b class='x y'>", "<hr />", lambda: '<a title="a>b">',
               lambda: "<a title='a+b'>", lambda: '<a title="a\'b">') + W(
        3, "<3", "< t>", "a<b", "x <y z", "x <_a>", lambda: '<t q=""', lambda: "<t q='x'>",
        "<http://x.org/a>", "<mailto:a@b.org>") + W(
        4, ticks, lambda: "\\%s" % ticks(), lambda: "`pg_temp_<the source's OID>`", lambda: "`<a b='c>`",
        lambda: "`a <b title=\"x\"> c`", lambda: "`a <b title=\"x\"> c`".replace("x", ticks()),
        "`a`", "``a`b``", "```a`b```") + W(
        6, "[x](gone.md)", "[x](gone2.md)", "[x](#a)", "[x][r]", "![x](gone.md)", "[x](<gone.md>)") + W(
        4, " src/gone/x{p}.c", " word", "*(Superseded 2026-12-17: y)*") + [
        lambda: '<img alt="%s">' % ticks(), lambda: "<img alt='%s'>" % ticks(),
        lambda: '<img alt="a>b%s">' % ticks(), lambda: "<img alt='%sb>a'>" % ticks(),
        lambda: '<t q="%s' % ticks(), lambda: "<t q=%s'" % ticks(), lambda: "<t%s" % ticks(),
        lambda: "<t q=%s>" % ticks(), lambda: "<t q='",
        lambda: "<http://x.org/%s>" % ticks(), lambda: "<HTTP://X.ORG/%s>" % ticks(),
        lambda: "<%s>" % ticks(), lambda: "< %s>" % ticks(), lambda: "\\\\\\`", lambda: '`<t q=\"`',
        "a`", "`a", "<!-- c -->", "<!-- c", "-->",
    ]


    def piece():
        chosen = rng.choice(PIECES)
        return chosen() if callable(chosen) else chosen


    def line():
        return " ".join(piece() for _ in range(rng.randint(1, 6)))
    serial = [0]


    def numbered(text):
        """Give every path of a line its own number, so each is found where it is rendered."""
        def rename(found):
            serial[0] += 1
            return " src/gone/x%d.c" % serial[0]
        return re.sub(r" src/gone/x\{p\}\.c", rename, text)

    for _ in range(count):
        text = [numbered(line()) for _ in range(rng.randint(1, 3))]
        kind = rng.random()
        if kind < 0.4:
            lines = ["# T", ""] + text
        elif kind < 0.65:
            lines = ["# T", "", "- " + text[0]] + ["  " + piece_line for piece_line in text[1:]]
        elif kind < 0.9:
            lines = ["# T", "", "> " + text[0]] + ["> " + piece_line for piece_line in text[1:]]
        else:
            lines = ["# T", "", "| h | k |", "|---|---|", "| " + text[0] + " | y |"]
        yield "\n".join(lines) + "\n"


def wide(rng, count):
    NOTE = "*(Superseded 2026-12-01: x"
    TOKENS = [
        "word", "x", "y",
        "[a](gone.md)", "[b](gone2.md)", "![i](gone3.md)",
        "[a](<gone a.md>)", '[t](gone.md "ti")',
        "src/gone/x.c", "src/gone9.c",
        "[", "]", "![", "\\[", "\\]",
        "`", "``", "`c`", "\\`", "\\``",
        "](", "[q](", "([z](gone4.md))",
        "(", ")", "<", ">", "<b>", "</b>", '<i title="', 'x">',
        "|", " | ",
        "[l][r]", "[r][]",
        "1.", "- ",
    ]

    NOTES = [NOTE, ")*"]
    tokens = TOKENS + NOTES
    for n in range(count):
        blocks = []
        for _ in range(rng.randint(1, 3)):
            for _ in range(rng.randint(1, 3)):
                blocks.append(" ".join(rng.choice(tokens) for _ in range(rng.randint(1, 5))))
            if rng.random() < 0.25:
                blocks.append("[r]: gone5.md")
            blocks.append("")
        yield "# T\n\n" + "\n".join(blocks) + "\n"


def chunks(rng, count):
    CHUNKS = [
        ["word {M}"], ["word words"], [""], ["## head {M}"], ["### head"],
        ["```", "code {M}", "```"], ["~~~", "code {M}", "~~~"], ["````", "```", "{M}", "````"],
        ["  ```", "code {M}", "  ```"], ["   ```", "code {M}", "   ```"],
        ["  ```", "code {M}", "      ```"], ["   ```", "code {M}", "    ```"],
        ["- item", "", "  ```", "code {M}", "  ```"], ["- item", "", "  ```", "code {M}", "      ```"],
        ["- ```", "  code {M}", "  ```"], ["- ```", "  code {M}"], ["1. ```", "   code {M}", "   ```"],
        ["10. item", "", "    ```", "    code {M}", "    ```"], ["10. item", "", "       ```", "code {M}", "       ```"],
        ["- item", "", "      ```", "{M}"], ["> ```", "> code {M}", "> ```"], ["> ```", "> code {M}"],
        ["> > ```", "> > {M}", "> > ```"], ["```", "code {M}"], ["```text", "{M}"],
        ["- item {M}"], ["* item {M}"], ["+ item {M}"], ["1. item {M}"], ["10. item {M}"], ["   - item {M}"],
        ["  1. item {M}"], ["-    item {M}"],
        ["- item", "  continued {M}"], ["- item", "", "  continued {M}"], ["- item", "", "      continued {M}"],
        ["- item", "", "        code {M}"], ["-    item", "", "      continued {M}"], ["-    item", "", "      ```", "{M}", "      ```"],
        ["- item", "  ## head {M}"], ["- item {M}", "  ## head"], ["- item", "", "  ## head {M}"],
        ["- # head {M}"], ["> # head {M}"], ["> ## head", "> {M}"], ["1. # head {M}"], ["* ## head {M}"],
        ["- item", "    ## head {M}"],
        ["- <div>", "  text {M}"], ["> <div>", "text {M}"], ["- item", "", "  <div>", "  text {M}"],
        ["- <div>", "text {M}"], ["<div>", "inside {M}", "</div>"], ["text", "<div>", "inside {M}"],
        ["<div/>x", "{M}"], ["   <div>", "{M}"], ["- <custom-tag>", "{M}"], ["> <script>", "{M}"],
        ["- <p>text</p> {M}"], ["- <b>bold</b> {M}"], ["- <b>bold</b> {M}"],
        ["> quoted {M}"], ["> quoted", "> more {M}"], ["> quoted", "lazy {M}"], ["> quoted", "", "> more {M}"],
        ["> > nested {M}"], [">", "> {M}"], [">no space {M}"],
        ["<!--", "inside {M}", "-->"], ["<!-- one line --> {M}"], ["<!-- c -->", "after {M}"],
        ["<!-- inside {M} --> after"], ["text <!-- c --> {M}"],
        ["  <!--", "inside {M}", "  -->"], ["   <!-- inside {M}", "   -->"], ["    <!-- code {M}", "    -->"],
        ["- item", "", "  <!-- inside {M}", "  -->"], ["- <!-- inside {M}", "after {M}"],
        ["- item", "", "  <!-- never closed {M}", "after {M}"], ["- <!-- never closed {M}", "after {M}"],
        ["> <!-- inside {M}", "> -->"], ["> <!-- never closed {M}", "after {M}"], ["> <!-- inside {M}", "> text {M}"],
        ["<!-- never closed {M}", "after {M}"], ["- item", "<!-- never closed {M}", "after {M}"],
        ["- item", "", "      <!-- code {M}", "after {M}"], ["-    item", "", "      <!-- inside {M}", "      -->"],
        ["Title", "==="], ["Title {M}", "---"], ["Title", "-"], ["Title", "   ---"], ["Title", "___"],
        ["`code {M}` after"], ["`code {M}", "more` after {M}"], ["text `open {M}", "close` {M}"],
        ["- `a {M}", "- b` {M}"], ["> `a {M}", "> b` {M}"], ["`a {M}` `b` {M}"], ["``a ` {M}`` b"],
        ["[l]({M} {L})"], ["[l]({L} \"t\")"], ["[l](", "{L})"], ["[l]({L}", "\"t\")"], ["[l](<a b>) {M}"],
        ["[l] {M}", "({L})"], ["[r]: {M}"], ["[r]:", "  {L}"], ["[r]: <{L}>", "[l][r]"], ["[r]: {L}", "", "[l][r]"],
        ["[l](see the {M} section)"], ["[a](b({L})"], ["`a[b]({L})`"],
        ["    code {M}"], ["", "    code {M}", "    more {M}"], ["text", "    lazy {M}"], ["\tcode {M}"],
        ["---"], ["***"], ["- item", "---"], ["> q", "---"], ["- item", "***"], ["text `a", "***", "{M}"],
        ["| a | b |", "|---|---|", "| {M} | x |"], ["| {M} | b |", "|---|---|", "| c | d |"],
        ["| a | b |", "|---|---|", "| {L} | x |"], ["| {L} | b |", "|---|---|", "| c | d |"],
        ["- item", "> quote in item {M}", "  lazy {M}"], ["- a", "- b {M}"], ["1. a", "2. b {M}"],
        ["- item", "", "  second paragraph {M}", "", "- next {M}"], ["- a {M}", "lazy {M}"],
        ["-     wide {M}"], ["-     wide", "", "      cont {M}"], ["-     wide", "", "          code {M}"],
        ["-          ```", "{M}"], ["  - nested {M}"], ["  - nested", "    cont {M}"], ["- a", "  - b {M}"],
        ["- a", "  - b", "      ```", "      {M}", "      ```"],
        ["> a", "> - b", ">   ```", ">   {M}", ">   ```"],
        ["- ```", "  a", "  ```", "after {M}"], ["- ```", "  a", "  ```", "after {M}", "- ```", "  b", "  ```"],
        ["- item", "", "  ```", "  a", "  ```", "", "  after {M}"], ["- item", "", "  ```", "  a", "  ```", "after {M}"],
        # Paragraph boundaries around inline code (the #434 review).
        ["text `a", "***", "{L} `"], ["text `a", "___", "{M} `"], ["> text `a", "> ***", "> {L} `"],
        ["text `a", "- - -", "{L} `"], ["text `a", "***", "{M}"], ["text `a {M}", "***", "b` {M}"],
        ["text `a", "| h | k |", "|---|---|", "| {L} | b ` |"], ["text `a", "h | k", "---|---", "{L} | b `"],
        ["text `a", "|---|---|", "{L} b`"], ["text `a", "| h | k | j", "|---|---|", "| {L} | b | c |"],
        ["| h | k |", "|---|---|", "| {L} | b ` |"], ["text `a | b", "|---|---|", "| {L} | x | y |"],
        ["text `a", "2. {L} `"], ["text `a", "1. {L} `"], ["text `a", "01. {L} `"], ["text `a", "10. {L} `"],
        ["text `a", "1) {L} `"], ["text `a", "0. {L} `"], ["text `a {M}", "2. b` {M}"],
        ["> `a", ">", "> {L} b`"], ["> - `a", "> - {L} b`"], ["> text `a", "> > {L} b`"],
        ["> text `a", "{L} b`"], ["> text `a", "lazy", "> {L} b`"], ["> > text `a", "> {L} b`"],
        ["> `a", "> > {L} b`"], ["- a `x", "-", "{L} `"], ["- a `x", "  - b {L} `"],
        ["- item `a", "  > b {L} `"], ["- > `a", "- > b {L} `"], ["text `a", "    {L} b`"],
        ["text `a", "[r]: http://example.invalid", "{L} `"], ["text `a", "[^1]: note", "{L} `"],
        ["-     {M}", "after {M}"], [">     {M}", "after {M}"], ["-    {M}", "after {M}"], [">    {M}", "> after {M}"],
        ["10.      {M}", "after {M}"], ["- >     {M}", "after {M}"], ["-     `a", "  b` {L}"],
        [">     `a", "> b` {L}"], ["-\t\t{M}", "after {M}"], ["-\t{M}", "after {M}"],
        ["See [a", "{M} b](gone.md)"], ["See [a](#x)", "{M}"], ["See [a [`b`]", "{M}] c"],
        ["[a](go(ne).md) {M}"], ["> a", ">", "> {M}"], ["-", "-", "{M}"],
    ]
    # List items and quotes: block starts inside them, tables in them, lazy lines.
    CHUNKS += [
        ["- - a `x", "      ***", "  {M}"], ["- - a `x", "      ## h", "  {M}"], ["- - a `x", "      - b {M} `", "  {L} `"],
        ["- - a `x", "      ```", "      y `", "      ```", "{L} `"], ["- - a `x", "    > {L} `", "  {M} `"],
        ["- - a `x", "    2. {L} `", "  {M}"], ["- - a `x", "  2. {L} `", "{M}"],
        ["- - a {M}", "", "    | h | k |", "    |---|---|", "    | {L} | b ` |"],
        ["- a {M}", "", "  | `h | k |", "  |---|---|", "  | {L} | b ` |"],
        ["> - text `a", ">   | h | k |", ">   |---|---|", ">   | {L} | b ` |"],
        ["> - text `a", "> | h | k |", "> |---|---|", "> | {L} | b ` |"],
        ["1. text `a", "2. {L} `", "  {M} `"], ["10. text `a", "2. {L} `", "    {M} `"], ["10. text `a", "    2. {L} `", "    {M} `"],
        ["10.      text `a", "  {L} `", "      2. {M} `"], ["> 1. text `a", "> 2. {L} `", ">    {M} `"],
        ["> - text `a", ">   2. {L} `", ">   {M} `"], ["> - > text `a", ">   > {L} `", ">     {M} `"],
        ["> - > text `a", ">   > > {L} `", ">   > {M} `"], ["> text `a", "> > x", "> {L} `", "> > {M} `"],
        ["> > text `a", "> {L} b`", "> > {M} `"], ["text `a", "***", "{L} `", "___", "{M} `"],
        ["text `a {M}", "2. b` {M}"], ["text `a {M}", "10. b` {M}"], ["text `a {M}", "01. b` {M}"],
        ["- item", "", "  text `a", "  2. {L} `", "  {M} `"], ["- item", "", "  text `a", "      x {L} `", "  {M} `"],
        ["- item", "", "      text", "lazy `a", "2. {L} `", "{M} `"], ["   text `a", "2. {L} `", "{M} `"],
        ["- item", "", "  text `a", "  ## h", "  {L} `", "{M}"], ["- item", "", "  text `a", "  | h | k |", "  |---|---|", "  | {L} |"],
        ["- text `a", "      code {L} `", "  {M} `"], ["- text `a", "    ```", "{L} `", "  {M} `"],
        ["- text `a", "    ## h", "{L} `"],
        ["- a", "  - b `x", "      ```", "      y", "      ```", "text `a", "| h | k |", "|---|---|", "| {L} | b ` |"],
        ["-     text `a", "  x {L} `", "  {M} `"], ["-     text `a", "      2. {L} `", "  {M}"],
        [">     text `a", "> x {L} `", "> {M} `"], ["| `h | k |", "|---|---|", "| {L} | b ` |", "| {M} | c ` |"],
        ["- | `h | k |", "  |---|---|", "  | {L} | b ` |"],
        ["- crit **v1 (off by `", "  until validated):**", "  | Signal | Threshold |", "  |---|---|", "  | {L} |"],
        ["text `a", "    ```", "{L} b`", "    ## h", "{M} b`"], ["> text `a", ">     x {L} `", "> {M} `"],
        ["- item", "", "      code `x", "  text {L} `", "  {M} `"], ["- - - a `x", "        ***", "      {L} `"],
        # An equals line after a paragraph inside a container: a setext underline GitHub
        # ends the paragraph at, which the module refuses rather than reads as text.
        ["- a `x", "  ===", "  {L} `"], ["> a `x", "> ===", "> {L} `"], ["> a `x", ">===", ">{L} `"],
        ["- a `x", "\t===", "\t{L} `"], ["1. a `x", "   ===", "   {L} `"], ["- - a `x", "    ===", "    {L} `"],
        ["- a", "  b `x", "  ===", "  {L} `"], ["- a `x", "  ===", "  {L} `", "  more {M}"],
        ["- a `x", "===", "{L} `"], ["> a `x", "===", "> {L} `"], ["text `a", "    ===", "{L} b`"],
        ["- a `x", "  === x", "  {L} `"], ["- a `x", "  = =", "  {L} `"], ["x", "", "===", "{L}"],
        ["- a `x", "     ===", "     {L} `"], ["10. a `x", "    ===", "    {L} `"],
        ["- a `x", "      ===", "      {L} `"], ["> a `x", ">   ===", "> {L} `"],
        # GitHub's code-span scan cache: an unmatched opener, then a span whose scan
        # leaves the cache stale for a shorter string, then two backticks a greedy
        # pairing would join but GitHub leaves literal, so the link is live.
        ["x ``` y", "``a ` M`` b", "text `a", "2. {L} `"],
        ["x ` y", "``a M`` b", "text `a", "2. {L} `"],
        ["x `` y", "``a ` M`` b", "text `a", "2. {L} `"],
        ["x ```` y", "``a ` M`` b", "text `a", "2. {L} `"],
        ["`", "text `a", "2. {L} `"],
        ["code M", "       ```", "``a ` M`` b", "text `a", "2. {L} `"],
        ["x ``` y", "``a ` M`` b", "text `a", "1. {L} `"],
        ["x ` y", "``a ` M`` b", "text `a", "2. {L} `"],
        ["x ``` y", "``a M`` b", "text `a", "2. {L} `"],
        ["x ``` y", "`a M` b", "text `a", "2. {L} `"],
    ]

    for _ in range(count):
        lines = []
        for _ in range(rng.randint(1, 14)):
            if lines and rng.random() < 0.5:
                lines.append('')
            lines.extend(rng.choice(CHUNKS))
        yield '\n'.join(line.replace('{M}', f'src/gone/ZZZ{n}.c').replace('{L}', f'[x](goneZZZ{n}.md)')
                        for n, line in enumerate(lines, 1)) + '\n'


PROBES = (bracket_mix, multiline, soup, links, targets, cache, sections, structure,
          paths, notes, gaps, tags, wide, chunks)
