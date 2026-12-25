"""Pin the CommonMark rules markdown_blocks follows, one case per rule."""

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import markdown_blocks  # noqa: E402


def kinds(text):
    return [line.kind for line in markdown_blocks.lines(text)]


class FenceTest(unittest.TestCase):
    def test_backtick_and_tilde_fences_open_and_close(self):
        for fence in ("```", "~~~"):
            with self.subTest(fence=fence):
                self.assertEqual(kinds(f"a\n{fence}\nb\n{fence}\nc"),
                                 ["text", "fence", "fence", "fence", "text"])

    def test_a_closer_must_be_at_least_as_long_as_the_opener(self):
        self.assertEqual(kinds("````\n```\nb\n````\nc"),
                         ["fence", "fence", "fence", "fence", "text"])
        self.assertEqual(kinds("~~~~\n~~~\n~~~~~\nc"), ["fence", "fence", "fence", "text"])

    def test_a_closer_has_only_spaces_after_its_run(self):
        self.assertEqual(kinds("```\n```text\nb\n```  \nc"),
                         ["fence", "fence", "fence", "fence", "text"])
        self.assertEqual(kinds("```\n``` x\nb\n```\nc"),
                         ["fence", "fence", "fence", "fence", "text"])
        self.assertEqual(kinds("```\nb\n```\t\nc"), ["fence", "fence", "fence", "text"])

    def test_a_closer_uses_the_opener_s_character(self):
        self.assertEqual(kinds("```\n~~~\n```\nc"), ["fence", "fence", "fence", "text"])
        self.assertEqual(kinds("~~~\n```\n~~~\nc"), ["fence", "fence", "fence", "text"])

    def test_indentation_of_up_to_three_spaces(self):
        # A fence must start at column 0: indented, it may lie in a list item.
        self.assertEqual(kinds("   ```\nb\n   ```\nc"), ["nested", "text", "nested", "text"])
        self.assertEqual(kinds("    ```\nb\n    ```"), ["text", "text", "text"])  # indented code
        self.assertEqual(kinds("```\nb\n    ```\nc\n```"), ["fence"] * 5)  # an indented closer
        self.assertEqual(kinds("```\nb\n\t```\nc\n```"), ["fence"] * 5)  # a tab-indented closer
        self.assertEqual(kinds("\t```\nb"), ["text", "text"])

    def test_a_backtick_info_string_may_not_hold_a_backtick(self):
        self.assertEqual(kinds("``` a`b\nc"), ["text", "text"])
        self.assertEqual(kinds("~~~ a`b\nc\n~~~"), ["fence", "fence", "fence"])

    def test_an_info_string_and_two_backticks(self):
        self.assertEqual(kinds("```text | x |\nb\n```"), ["fence", "fence", "fence"])
        self.assertEqual(kinds("``\nb"), ["text", "text"])
        self.assertEqual(kinds("~~\nb"), ["text", "text"])

    def test_an_unclosed_fence_runs_to_the_end(self):
        self.assertEqual(kinds("```\n# heading\n<!--"), ["fence", "fence", "fence"])


class HeadingTest(unittest.TestCase):
    def test_atx_headings(self):
        for text, expected in (("# A", (1, "A")), ("###### F", (6, "F")), ("## B", (2, "B")),
                               ("##\tTab", (2, "Tab")), ("#", (1, "")), ("## C ##", (2, "C")),
                               ("## D #  ", (2, "D")), ("## E#", (2, "E#")),
                               ("## #412 Superseded", (2, "#412 Superseded")),
                               ("## C\t##", (2, "C")), ("## G ##\t", (2, "G"))):
            with self.subTest(text=text):
                self.assertEqual(markdown_blocks.heading(text), expected)

    def test_not_headings(self):
        for text in ("#412 superseded", "#superseded", "####### Seven", "    # Code",
                     "text # not", "\t# tab"):
            with self.subTest(text=text):
                self.assertIsNone(markdown_blocks.heading(text))

    def test_a_heading_inside_a_fence_or_a_comment_is_not_a_heading(self):
        self.assertEqual(kinds("```\n# A\n```\n<!--\n# B\n-->\n# C"),
                         ["fence", "fence", "fence", "comment", "comment", "comment", "heading"])


class CommentTest(unittest.TestCase):
    def test_a_comment_block_ends_on_the_line_with_its_closer(self):
        self.assertEqual(kinds("<!-- one line -->\nb"), ["comment", "text"])
        self.assertEqual(kinds("<!--\n| a | b |\n -->\nc"), ["comment"] * 3 + ["text"])
        self.assertEqual(kinds("<!-- a\nb -->\nc"), ["comment", "comment", "text"])

    def test_a_comment_whose_opener_holds_its_closer_is_one_line(self):
        self.assertEqual(kinds("<!-->\nb\n-->\nc"), ["comment", "text", "text", "text"])
        self.assertEqual(kinds("<!--->\nb"), ["comment", "text"])

    def test_a_comment_opener_must_start_the_line(self):
        self.assertEqual(kinds("text <!-- not a block\nb"), ["html", "text"])  # refused
        self.assertEqual(kinds("    <!-- code\nb"), ["text", "text"])

    def test_text_lines_carry_no_level(self):
        line, = markdown_blocks.lines("plain")
        self.assertEqual((line.kind, line.level, line.heading), ("text", 0, ""))

    def test_line_numbers_start_at_one(self):
        self.assertEqual([line.number for line in markdown_blocks.lines("a\n# b\nc")], [1, 2, 3])



class RefusedTest(unittest.TestCase):
    """Blocks a check refuses: their lines must not be read as text."""

    def test_a_type_6_start_needs_only_its_tag(self):
        # "/>" and text follow at once, or three spaces precede: still a block start.
        for text in ("<div/>text", "   <div/>x", "<p/>", "   <table class='x'>", "   <DIV>"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_a_lone_tag_indented_or_with_trailing_whitespace(self):
        for text in ("   <custom-tag>", "<custom-tag> \t", "  </custom-tag>", "   <a b='c'>"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_thematic_breaks(self):
        for text in ("***", "___", "- - -", " * * * ", "   ***", "----"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.thematic(text))
        for text in ("a *** b", "**", "*_*", " - - ", "", "    ***", "***x", "\t***"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.thematic(text))

    def test_only_a_bullet_or_an_item_numbered_one_interrupts_a_paragraph(self):
        for text in ("- x", "* x", "+ x", "1. x", "1) x", "01. x", "001) x", "  - x"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.interrupting_item(text))
        for text in ("2. x", "10. x", "0. x", "-", "1.x", "    - x", "\t- x", "x 1. y", "11. x"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.interrupting_item(text))

    def test_a_bare_marker(self):
        for text in ("-", "*", "1.", "10)", "  -"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.bare_marker(text))
        for text in (">", "a", "- x", "1", "    -", "\t-"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.bare_marker(text))

    def test_content_past_block_quote_markers(self):
        # As CommonMark has it, up to three spaces may stand before a marker inside another.
        for text, content in {"> a": "a", ">> a": "a", "  > > a": "a", ">a": "a", "a": "a", "> ": "",
                              "> -": "-", ">": "", ">  > a": "a", ">   > a": "a", ">    > a": "a",
                              ">  >  > a": "a"}.items():
            with self.subTest(text=text):
                self.assertEqual(markdown_blocks.after_quotes(text), content)
        for text in (">     code", "    code", "\t> a", ">     > a", ">  >     a"):
            with self.subTest(text=text):
                self.assertIsNone(markdown_blocks.after_quotes(text))

    def test_a_line_blank_past_its_quote_markers_is_blank(self):
        # However wide the line is indented past its markers, it is a blank line inside the
        # quote: no paragraph stands open after it, so an equals line or a break is no underline.
        for text in (">   ", ">> \t", ">", ">          ", "  >     "):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.quote_blank(text))
        for text in ("> a", "a", "   ", "", ">     a", "    > a", "> > a"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.quote_blank(text))
        for text in (">           \n===", ">     \n---", ">\n***"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["text"] * 2)
        self.assertEqual(kinds("word\n> a\n==="), ["text", "text", "text"])
        # So an equals line after it is a paragraph, not a setext heading's underline.
        for text in (">     \n> ===", "> text\n>     \n> ===", ">     \n    ==="):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["text"] * (text.count("\n") + 1))

    def test_quote_markers_are_counted(self):
        # The counts are markdown-it-py's: `>  > a`, `>   > a` and `>    > a` each open two
        # block quotes, and `>     > a` opens one that holds code.
        for text, count in {"> a": 1, ">> a": 2, "  > > a": 2, ">>>a": 3, " >	a": 1, "a > b": 0,
                            "    > a": 0, "": 0, ">  > a": 2, ">   > a": 2, ">    > a": 2, ">     > a": 1,
                            ">  >  > a": 3, "> >   > a": 3, "  >  > a": 2}.items():
            with self.subTest(text=text):
                self.assertEqual(markdown_blocks.quote_markers(text), count)

    def test_code_past_a_marker(self):
        # Four spaces or more past the one a marker calls its own: GitHub shows the line as code.
        for text in ("-     x", ">     x", "- >     x", "10.      x", "*\t\tx"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.code_after_marker(text))
        for text in ("-    x", ">    x", "text", "- x", "-", ">", "-\tx", "- >    x", "    - x", "\t- x"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.code_after_marker(text))

    def test_delimiter_rows(self):
        for text in ("|---|---|", "---|---", "| :-: | -: |", " :-- | --: ", "---", "|---|---", ":-:",
                     "|-", "---|"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.delimiter_row(text))
        for text in ("a | b", "--- x", "    ---|---", "", "|--- x", "| --- | x |"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.delimiter_row(text))

    def test_a_block_quote_never_lies_in_a_list_item_or_holds_one(self):
        # RULES §7: each block quote stands at column 0 on a line of its own.
        for text in ("> - x", "> 1. x", ">> - x", "> > 10. x", "- > x", "* > x", "10. > x", "- - > x",
                     "  > x", "   > x", "    > x", "\t> x", "x\n  > x", "- >x", "-\t>x",
                     ">  - x", ">   - x", ">    - x", ">  2. x", ">  > ```", ">    > # h", ">  > <!-- c",
                     "> > x", ">> x", ">>>a", ">  > x", ">   > x", ">    > x", "> >  > x"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text)[-1], "nested")
        for text in ("> x", "- x", "a > b", "x -> y", ">x", "->", ">     > x", ">     >> x"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["text"])

    def test_quote_prefixes_and_items(self):
        self.assertEqual(markdown_blocks.quote_prefix("> > x"), "> > ")
        self.assertEqual(markdown_blocks.quote_prefix("> a"), "> ")
        self.assertEqual(markdown_blocks.quote_prefix(">    > x"), ">    > ")
        self.assertEqual(markdown_blocks.quote_prefix("    > x"), "")
        self.assertEqual(markdown_blocks.quote_prefix(">>x"), ">>")
        self.assertEqual(markdown_blocks.quote_prefix("  >x"), "  >")
        self.assertEqual(markdown_blocks.quote_prefix("x > y"), "")
        for text in ("- x", "2. x", "10) x", "  * x"):
            with self.subTest(text=text):
                self.assertTrue(markdown_blocks.list_item(text))
        for text in ("x", "-", "1.x", "    - x"):
            with self.subTest(text=text):
                self.assertFalse(markdown_blocks.list_item(text))

    def test_code_past_a_marker_after_a_quote(self):
        self.assertFalse(markdown_blocks.code_after_marker(">    x"))
        self.assertTrue(markdown_blocks.code_after_marker(">     x"))


    def test_html_blocks_other_than_comments(self):
        for text in ("<div>", "</div>", "<details>", "<DIV class='x'>", "<script>x", "<?php",
                     "<!DOCTYPE html>", "<![CDATA[x]]>", "   <div>", "<span>", "<b class='x'>"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_every_type_1_and_type_6_tag_interrupts_a_paragraph(self):
        # Each tag bare, with nothing after its name, so only its own rule can match.
        tags = ("script pre style textarea address article aside base basefont blockquote "
                "body caption center col colgroup dd details dialog dir div dl dt fieldset "
                "figcaption figure footer form frame frameset h1 h2 h3 h4 h5 h6 head header "
                "hr html iframe legend li link main menu menuitem nav noframes ol optgroup "
                "option p param search section source summary table tbody td tfoot th thead "
                "title tr track ul").split()
        for tag in tags:
            for line in (f"<{tag}", f"<{tag.upper()}", f"</{tag}"):
                if line.startswith("</") and tag in ("script", "pre", "style", "textarea"):
                    continue  # type 1 starts with an opening tag only
                with self.subTest(line=line):
                    self.assertEqual(kinds("a\n" + line), ["text", "html"])

    def test_a_lone_tag_is_refused_even_inside_a_paragraph(self):
        # CommonMark reads it as paragraph text there; refusing it is stricter.
        for text in ("a\n<span>", "a\n</span>", "a\n<custom-tag x=1/>"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text)[-1], "html")

    def test_a_lone_tag_after_a_break_a_definition_or_code(self):
        for before in ("---", "[r]: http://example.invalid", "    code"):
            with self.subTest(before=before):
                self.assertEqual(kinds(before + "\n<custom-tag>")[-1], "html")

    def test_a_quoted_attribute_may_hold_angle_brackets(self):
        for text in ('<a title=">">', "<a title='<'>", '<a href="x" title=">"/>'):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_a_comment_with_text_after_its_closer_is_refused(self):
        self.assertEqual(kinds("<!-- note --> See src/x.c"), ["html"])
        self.assertEqual(kinds("<!--\nnote\n--> after"), ["comment", "comment", "html"])
        self.assertEqual(kinds("<!-- a --> \t\nb"), ["comment", "text"])
        self.assertEqual(kinds("<!-- a --> b -->"), ["html"])  # the first closer ends it

    def test_a_carriage_return_is_refused(self):
        self.assertEqual(kinds("a\r\nb"), ["cr", "text"])
        self.assertEqual(kinds("```\r\ncode\n```"), ["cr", "text", "fence"])
        self.assertEqual(kinds("| x\r | y |"), ["cr"])
        self.assertEqual(markdown_blocks.unsupported(markdown_blocks.lines("a\n\rb")).number, 2)

    def test_only_spaces_and_tabs_make_a_line_blank(self):
        # A line of U+00A0 is paragraph text, so the next underline is setext.
        self.assertEqual(kinds("\u00a0\n---"), ["text", "setext"])
        self.assertEqual(kinds(" \t\n---"), ["text", "text"])

    def test_heading_text_keeps_a_no_break_space(self):
        self.assertEqual(markdown_blocks.heading("# A\u00a0"), (1, "A\u00a0"))
        self.assertEqual(markdown_blocks.heading("# A \t"), (1, "A"))

    def test_a_block_start_indented_or_after_a_marker_is_refused(self):
        # Each start bare, so only its own rule can match. Inside a list item or a
        # block quote a block can end where this module does not see it end.
        for start in ("```", "~~~", "# h", "###### h", "<!-- c", "<div>", "</div>", "<custom-tag>",
                      "<script>", "<?php"):
            for prefix in (" ", "  ", "   ", "- ", "1. ", "> ", "> > ", "- > ", "* ", "10. ", "> - "):
                alone = kinds(start)[0]
                self.assertIn(alone, ("fence", "heading", "comment", "html"))
                for lead in (" ", "  ", "   ", "- ", "1. ", "> ", "> > ", "- > ", "* ", "10. ",
                             "> - ", "-    "):
                    with self.subTest(line=lead + start):
                        # indented: an HTML block is "html" either way; all else is "nested"
                        self.assertEqual(kinds(lead + start)[0],
                                         "html" if alone == "html" and not lead.strip() else "nested")
        # A continuation line indented four past the item's content is code inside it.
        self.assertEqual(kinds("- item\n\n      ```\nlive"), ["text", "text", "text", "text"])
        self.assertEqual(kinds("- item\n\n  ```\n  code\nlive"), ["text", "text", "nested", "text", "text"])

    def test_text_after_a_marker_is_text(self):
        for text in ("- item with `code`", "> quoted `x`", "1. <https://example.invalid>",
                     "- <b>bold</b> text", "> ", "-", "2026.12 notes",
                     "-x", ">emphasised*", "1.of a kind", "+ item", "-```", ">     ```", ">#h",
                     "2026. notes", "1.  x"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["text"])

    def test_markerless_lines_are_not_nested(self):
        # after_markers gives None without a marker, and for content indented as code.
        for text in ("text", "  text", "      code", "    - item", "\t- item", "a > b", "x - y",
                     "-", "1.x"):
            self.assertIsNone(markdown_blocks.after_markers(text), text)
        self.assertEqual(markdown_blocks.after_markers("> - 1. ### h"), "### h")
        self.assertEqual(markdown_blocks.after_markers("-     code"), "code")   # a wide marker
        self.assertIsNone(markdown_blocks.after_markers(">     ```"))          # code in a quote

    def test_a_comment_inside_a_line_of_text_is_refused(self):
        # GitHub hides what follows, up to the closer.
        for text in ("text <!-- hidden", "a <!-- b --> c", "- text <!-- x", "`<!--` in a span",
                     "1. text <!-- x", "> text <!-- x"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_not_html_blocks(self):
        for text in ("<https://example.invalid>", "    <div>", "<b> bold </b> text", "a < b",
                     "<a title=\">\"> text", "<a b>c>", "<textareax>x", "<custom-tag> text",
                     "<a b='c'> text", "</custom-tag> x", "x --> y", "<!- x", "- x --> y"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["text"])

    def test_setext_underlines(self):
        self.assertEqual(kinds("Title\n====="), ["text", "setext"])
        self.assertEqual(kinds("Title\n  ---  "), ["text", "setext"])
        self.assertEqual(kinds("a\n\n---"), ["text", "text", "text"])        # a thematic break
        self.assertEqual(kinds("- item\n---"), ["text", "text"])             # after a list item
        self.assertEqual(kinds("> quote\n==="), ["text", "text"])
        self.assertEqual(kinds("1. item\n---"), ["text", "text"])
        self.assertEqual(kinds("# h\n---"), ["heading", "text"])
        # Indented four: GitHub reads it as lazy text, but an equals line after a
        # paragraph may be an underline inside a list item or a block quote, which
        # this module does not track, so it is refused rather than read.
        self.assertEqual(kinds("Title\n    ==="), ["text", "setext"])
        self.assertEqual(kinds("- a `\n  ===\n  b`"), ["text", "setext", "text"])
        self.assertEqual(kinds("> a `\n> ===\n> b`"), ["text", "setext", "text"])
        self.assertEqual(kinds("> a `\n>===\n>b`"), ["text", "setext", "text"])
        self.assertEqual(kinds("- a `\n\t===\n\tb`"), ["text", "setext", "text"])
        self.assertEqual(kinds("- a\n  b `\n  ===\n  c`"), ["text", "text", "setext", "text"])
        self.assertEqual(kinds("1. a `\n   ===\n   b`"), ["text", "setext", "text"])
        self.assertEqual(kinds("- - a `\n    ===\n    b`"), ["text", "setext", "text"])
        self.assertEqual(kinds("- a `\n===\nb`"), ["text", "text", "text"])   # lazy, at column 0
        self.assertEqual(kinds("> a `\n===\n> b`"), ["text", "text", "text"])
        self.assertEqual(kinds("x\n\n==="), ["text", "text", "text"])         # no paragraph open
        self.assertEqual(kinds("x\n\n  ==="), ["text", "text", "text"])
        self.assertEqual(kinds("> a\n\n> ==="), ["text", "text", "text"])
        self.assertEqual(kinds("  - ==="), ["text"])                          # an item, indented
        self.assertEqual(kinds("text\n  - ==="), ["text", "text"])            # an item after a paragraph
        self.assertEqual(kinds("===\nx"), ["text", "text"])
        self.assertEqual(kinds("- ==="), ["text"])                            # an item, not an underline
        self.assertEqual(kinds("- a `\n  === x\n  b`"), ["text", "text", "text"])
        self.assertEqual(kinds("- a `\n  = =\n  b`"), ["text", "text", "text"])
        self.assertEqual(kinds("Title\n=-="), ["text", "text"])             # mixed
        self.assertEqual(kinds("Title\n-=-"), ["text", "text"])
        self.assertEqual(kinds("Title\n-"), ["text", "setext"])       # one character is enough
        self.assertEqual(kinds("Title\n="), ["text", "setext"])
        self.assertEqual(kinds("Title\n   ---"), ["text", "setext"])  # indented three
        self.assertEqual(kinds("Title\n___"), ["text", "text"])       # other characters
        self.assertEqual(kinds("Title\n***"), ["text", "text"])
        self.assertEqual(kinds("Title\n=-"), ["text", "text"])
        self.assertEqual(kinds("- item\n   ---"), ["text", "text"])
        self.assertEqual(kinds("Title\n---\t"), ["text", "setext"])  # a trailing tab
        # A setext heading's underline follows a paragraph line only: not indented code,
        # which starts where no paragraph stands open, nor a thematic break.
        self.assertEqual(kinds("---\n==="), ["text", "text"])
        self.assertEqual(kinds("***\n==="), ["text", "text"])
        self.assertEqual(kinds("    code\n  ="), ["text", "text"])
        self.assertEqual(kinds("text\n***\n==="), ["text", "text", "text"])
        self.assertEqual(kinds("- item\n\n      code\n  ==="), ["text"] * 4)
        self.assertEqual(kinds("text\n    code\n==="), ["text", "text", "setext"])
        self.assertEqual(kinds("\tcode\n="), ["text", "text"])

    def test_unsupported_returns_the_first_refused_line(self):
        found = markdown_blocks.unsupported(markdown_blocks.lines("a\n\n<div>\nT\n==="))
        self.assertEqual((found.number, found.kind), (3, "html"))
        for kind, text in (("nested", "x\n  ```"), ("cr", "x\na\r"), ("setext", "T\n-")):
            found = markdown_blocks.unsupported(markdown_blocks.lines(text))
            self.assertEqual((found.number, found.kind), (2, kind))
        self.assertIn("column 0", markdown_blocks.refusal(markdown_blocks.lines("- ```")[0]))
        self.assertIn("ATX headings", markdown_blocks.refusal(markdown_blocks.lines("<div>")[0]))
        self.assertIsNone(markdown_blocks.unsupported(markdown_blocks.lines("a\n\nb")))


if __name__ == "__main__":
    unittest.main()
