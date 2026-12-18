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
        self.assertEqual(kinds("   ```\nb\n   ```\nc"), ["fence", "fence", "fence", "text"])
        self.assertEqual(kinds("    ```\nb\n    ```"), ["text", "text", "text"])
        self.assertEqual(kinds("```\nb\n    ```\nc\n```"), ["fence"] * 5)  # an indented closer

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
        for text, expected in (("# A", (1, "A")), ("###### F", (6, "F")), ("   ## B", (2, "B")),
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
        self.assertEqual(kinds("<!--\n| a | b |\n -->x\nc"), ["comment"] * 3 + ["text"])
        self.assertEqual(kinds("   <!-- a\nb -->\nc"), ["comment", "comment", "text"])

    def test_a_comment_whose_opener_holds_its_closer_is_one_line(self):
        self.assertEqual(kinds("<!-->\nb\n-->\nc"), ["comment", "text", "text", "text"])
        self.assertEqual(kinds("<!--->\nb"), ["comment", "text"])

    def test_a_comment_opener_must_start_the_line(self):
        self.assertEqual(kinds("text <!-- not a block\nb"), ["text", "text"])
        self.assertEqual(kinds("    <!-- code\nb"), ["text", "text"])

    def test_text_lines_carry_no_level(self):
        line, = markdown_blocks.lines("plain")
        self.assertEqual((line.kind, line.level, line.heading), ("text", 0, ""))

    def test_line_numbers_start_at_one(self):
        self.assertEqual([line.number for line in markdown_blocks.lines("a\n# b\nc")], [1, 2, 3])



class RefusedTest(unittest.TestCase):
    """Blocks a check refuses: their lines must not be read as text."""

    def test_html_blocks_other_than_comments(self):
        for text in ("<div>", "</div>", "<details>", "<DIV class='x'>", "<script>x", "<?php",
                     "<!DOCTYPE html>", "<![CDATA[x]]>", "   <div>", "<span>", "<b class='x'>"):
            with self.subTest(text=text):
                self.assertEqual(kinds(text), ["html"])

    def test_a_lone_tag_cannot_interrupt_a_paragraph(self):
        self.assertEqual(kinds("a\n<span>"), ["text", "text"])
        self.assertEqual(kinds("a\n<div>"), ["text", "html"])  # a type 6 tag can
        self.assertEqual(kinds("a\n<DIV>"), ["text", "html"])  # in any case

    def test_not_html_blocks(self):
        for text in ("<https://example.invalid>", "    <div>", "<b> bold </b> text", "a < b"):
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
        self.assertEqual(kinds("Title\n    ==="), ["text", "text"])         # indented four
        self.assertEqual(kinds("Title\n=-="), ["text", "text"])             # mixed
        self.assertEqual(kinds("Title\n-=-"), ["text", "text"])

    def test_unsupported_returns_the_first_refused_line(self):
        found = markdown_blocks.unsupported(markdown_blocks.lines("a\n\n<div>\nT\n==="))
        self.assertEqual((found.number, found.kind), (3, "html"))
        self.assertIsNone(markdown_blocks.unsupported(markdown_blocks.lines("a\n\nb")))


if __name__ == "__main__":
    unittest.main()
