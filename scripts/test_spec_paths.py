"""Exercise the spec path check on a small repository built for each case.

The fixture's main spec, SPECS_TEXT, holds every shape the check must read or
leave out; a case changes one line of it and asserts the outcome. A path under
src/gone/ is never in the tree, so citing it in live text must fail.
"""

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECK = Path(__file__).with_name("check_spec_paths.py")
IDENTITY = ("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid")
SPECS = "specs/lakehouse/"
GOALS = SPECS + "00-goals.md"
OTHER = SPECS + "other.md"
HERE = "src/backend/access/lakehouse/fdw.c"

CODE = {  # what the tree holds
    HERE: "x\n",
    "src/test/lakehouse/fixtures/check.py": "x\n",
    "scripts/tool.py": "x\n",
    ".github/postgres-base": "0" * 40 + "\n",
    ".githooks/pre-commit": "x\n",
    "contrib/README": "x\n",
    "doc/src/sgml/intro.sgml": "x\n",
}
RECORDS = {  # never read: each names a path that is not in the tree
    SPECS + "retro/m0.md": "# Retro\n\nWas `src/gone/retro.c`.\n",
    SPECS + "handoffs/h.md": "# Handoff\n\nWas `src/gone/handoff.c`.\n",
    SPECS + "HANDOFF-x.md": "# Handoff\n\nWas `src/gone/session.c`.\n",
    SPECS + "upstream/p.md": "# Proposal\n\nWould touch `src/gone/upstream.c`.\n",
}
MODULE = {SPECS + "modules/01a-module.md": "# Module\n\nSee `scripts/tool.py`.\n"}
LOOP = 'for dep in ./src/lib.rs; do echo "$root/core/anvai-io-plan/$dep"; done'
SPECS_TEXT = f"""# Goals

Code lives in `src/backend/access/lakehouse/` and in `{HERE}`.
Run `scripts/tool.py` (see [the fixture](../../src/test/lakehouse/fixtures/check.py)).
The base is `.github/postgres-base`, the hook `.githooks/pre-commit`; see `contrib/README`
and `doc/src/sgml/intro.sgml`.
Build output: `src/backend/access/lakehouse/core/target/release/examples/probe`.
Another repository: `src/datafusion/native_tiles/mod.rs`.
Not paths: `config/credentials`, `config/infra`, `config/loadTable`.
A former name and a placeholder: `specs/iceberg`, `specs/lakehouse/retro/mN.md`.
Planned, not built: `src/test/isolation/lakehouse`.
Without quotes: {HERE}, and a directory src/test/lakehouse/.
Not citations: my_src/gone/a.c, v2src/gone/b.c, file.src/gone/d.c, x-src/gone/e.c,
https://example.invalid/src/gone/c.c.
A link to another site: [upstream](https://example.invalid/x), [mail](MAILTO:a@example.invalid).
A link to this page: [here](#goals).
A titled link: [the tool](../../scripts/tool.py "the tool").
Spaced: [the tool]( ../../scripts/tool.py ), quoted: [the tool](../../scripts/tool.py 'it').
An angled link: [the directory](<../../src/backend/access/lakehouse>).
A query and an escape: [q](../../scripts/tool.py?raw=1), [e](../../scripts/t%6Fol.py).
Code, not links: `handlers[kind](ctx)` and `[INFO]: done`.
By reference: see [the fixture] and [the goals][goals].
[the fixture]: ../../src/test/lakehouse/fixtures/check.py
[goals]: #goals "Goals"
[^1]: a footnote, not a link target.

```sh
root=src/backend/access/lakehouse
{LOOP}
handlers[kind](ctx)
```

## Superseded

Was `src/gone/in-a-section.c`, and so was [that](gone/section.md).

### Still superseded, at a lower level

Was `src/gone/in-a-subsection.c`.

```
`src/gone/in-a-superseded-fence.c`
```

## 9. Superseded · 2026-12-13

Was `src/gone/in-a-numbered-section.c`.

## Expiring superseded snapshots

Is `{HERE}`.

#412 wrapped a paragraph line that says superseded; `{HERE}` follows it.

#### Current again

*(Superseded 2026-12-17: was `src/gone/in-a-note.c`, a note
that runs across lines and names `src/gone/second.c` too)* Now `{HERE}`.
Before *(Superseded 2026-12-17: was `src/gone/in-a-note-mid-line.c` (old) `src/gone/x.c`)* after `{HERE}`.
*(Superseded 2026-12-17: never closed, and names `src/gone/unclosed.c`

After a blank line `{HERE}` is read again.
*(Superseded 2026-12-17: never closed again, names `src/gone/unclosed-again.c`
### A heading ends the note
After that heading `{HERE}` is read.

```text
*(Superseded 2026-12-17: a note inside a fence)
```
After the backtick fence `{HERE}` is still read.

~~~
## Superseded, inside a tilde fence
~~~
After the tilde fence `{HERE}` is still read.

<!--
`src/gone/in-a-comment.c`
-->
After the comment `{HERE}` is read.
"""


class SpecPathsTest(unittest.TestCase):
    def setUp(self):
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        self.root = Path(tempdir.name)
        subprocess.run(["git", "init", "-q", "-b", "main", str(self.root)], check=True)
        self.write({**CODE, **RECORDS, **MODULE, GOALS: SPECS_TEXT, OTHER: "# Other\n\nText.\n"})
        self.commit()

    # Building the fixture.

    def write(self, tree):
        for path, content in tree.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(content, bytes):
                target.write_bytes(content)
            else:
                target.write_text(content)

    def commit(self):
        subprocess.run(["git", "-C", str(self.root), *IDENTITY, "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(self.root), *IDENTITY, "commit", "-q", "-m", "fixture"],
                       check=True)

    def change(self, tree):
        """Edit files and commit, as a later change would."""
        self.write(tree)
        self.commit()

    def check(self, root=None):
        result = subprocess.run([sys.executable, "-B", str(CHECK), "--root", str(root or self.root)],
                                capture_output=True, text=True)
        self.assertIn(result.returncode, (0, 1, 2), result.stderr)
        return result

    def line_of(self, needle):
        return SPECS_TEXT.split("\n").index(needle) + 1

    def rewrite(self, line, new):
        """Replace one line of the fixture's main spec and commit; return the line's number."""
        self.assertEqual(SPECS_TEXT.count(line), 1, line)
        self.change({GOALS: SPECS_TEXT.replace(line, new)})
        return self.line_of(line)

    def fails_on(self, line, gone, number=None):
        """Put `gone` in place of the fixture's live path on `line`: the check must report it."""
        self.assertIn(HERE, line)
        number = self.rewrite(line, line.replace(HERE, gone, 1)) if number is None else number
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: {gone}, which is not in the tree", result.stderr)

    def cited(self, path, number=5):
        return f"{OTHER}:{number}: {path}, which is not in the tree"

    def problems(self, result):
        """The problem lines of a failing run, without their indentation."""
        return [line.strip() for line in result.stderr.splitlines()[1:]]

    def other(self, body):
        """Make OTHER '# Other', a blank line, 'Text.', a blank line and `body` (line 5)."""
        self.change({OTHER: "# Other\n\nText.\n\n" + body + "\n"})
        return self.check()

    # Agreement.

    def test_agreement(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(),
                         "spec paths: 36 citations resolve (8 exceptions in use)")

    def test_records_and_proposals_are_not_read(self):
        # RECORDS name four paths that are not in the tree, and none is reported.
        for path in ("retro.c", "handoff.c", "session.c", "upstream.c"):
            self.assertNotIn(path, self.check().stderr)

    def test_superseded_text_and_comments_may_name_former_paths(self):
        for path in ("in-a-section.c", "in-a-subsection.c", "in-a-superseded-fence.c",
                     "in-a-numbered-section.c", "in-a-note.c", "second.c",
                     "in-a-note-mid-line.c", "unclosed.c", "unclosed-again.c",
                     "in-a-comment.c"):
            self.assertNotIn(path, self.check().stderr)

    # What counts as superseded: RULES §7's conventions.

    def test_a_heading_that_only_mentions_the_word_is_live(self):
        self.fails_on(f"Is `{HERE}`.", "src/gone/under-a-live-heading.c")

    def test_a_line_starting_with_a_hash_is_not_a_heading(self):
        self.fails_on(f"#412 wrapped a paragraph line that says superseded; `{HERE}` follows it.",
                      "src/gone/after-a-pr-number.c")

    def test_a_superseded_section_ends_at_a_heading_of_its_level(self):
        # "## Expiring superseded snapshots" ends "## 9. Superseded · …", while the
        # "### Still superseded" heading inside "## Superseded" does not end it.
        self.fails_on(f"Is `{HERE}`.", "src/gone/after-the-section.c")
        self.setUp()
        line = "Was `src/gone/in-a-subsection.c`."
        self.rewrite(line, line.replace("in-a-subsection", "still-in-the-subsection"))
        self.assertEqual(self.check().returncode, 0)

    def test_a_superseded_heading_needs_its_word_first(self):
        for heading in ("## Not superseded", "## Never superseded", "## The superseded column",
                        "## Not Superseded", "## The Superseded column"):
            with self.subTest(heading=heading):
                self.setUp()
                self.change({GOALS: SPECS_TEXT.replace("## 9. Superseded · 2026-12-13", heading)})
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn("src/gone/in-a-numbered-section.c", result.stderr)

    def test_a_superseded_heading_may_carry_a_section_number(self):
        for heading in ("## 9. Superseded", "## 2.1 Superseded decisions", "### Superseded"):
            with self.subTest(heading=heading):
                self.setUp()
                self.change({GOALS: SPECS_TEXT.replace("## 9. Superseded · 2026-12-13", heading)})
                self.assertEqual(self.check().returncode, 0)

    def test_the_word_is_case_sensitive_and_whole(self):
        for heading in ("## superseded", "## Supersededness"):
            with self.subTest(heading=heading):
                self.setUp()
                self.change({GOALS: SPECS_TEXT.replace("## 9. Superseded · 2026-12-13", heading)})
                self.assertEqual(self.check().returncode, 1)

    def test_a_note_needs_its_date_on_the_same_line(self):
        line = "*(Superseded 2026-12-17: never closed, and names `src/gone/unclosed.c`"
        for note in ("*(Superseded: undated, names `src/gone/undated.c`)*",
                     "*(Superseded\n2026-12-17: dated a line late, names `src/gone/undated.c`)*",
                     "*(superseded 2026-12-17: lower case, names `src/gone/undated.c`)*",
                     "*(Superseded 17-12-2026: another date order, `src/gone/undated.c`)*"):
            with self.subTest(note=note):
                self.setUp()
                number = self.rewrite(line, note) + note.count("\n")
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(f"{GOALS}:{number}: src/gone/undated.c", result.stderr)

    def test_a_note_ends_at_a_blank_line(self):
        self.fails_on(f"After a blank line `{HERE}` is read again.", "src/gone/after-a-blank.c")

    def test_a_note_ends_at_a_fence(self):
        result = self.other("*(Superseded 2026-12-17: never closed\n```\nx\n```\n"
                            "After `src/gone/after-a-fence-note.c`.")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/gone/after-a-fence-note.c", 9), result.stderr)

    def test_a_note_ends_at_a_heading(self):
        self.fails_on(f"After that heading `{HERE}` is read.", "src/gone/after-a-heading.c")

    def test_text_after_a_note_on_its_line_is_read(self):
        self.fails_on("that runs across lines and names `src/gone/second.c` too)* "
                      f"Now `{HERE}`.", "src/gone/after-the-note.c")

    def test_a_note_ends_at_its_closer_not_at_a_parenthesis(self):
        self.fails_on("Before *(Superseded 2026-12-17: was `src/gone/in-a-note-mid-line.c` (old) "
                      f"`src/gone/x.c`)* after `{HERE}`.", "src/gone/after-a-mid-line-note.c")

    def test_text_before_a_note_on_its_line_is_read(self):
        line = ("Before *(Superseded 2026-12-17: was `src/gone/in-a-note-mid-line.c` (old) "
                f"`src/gone/x.c`)* after `{HERE}`.")
        number = self.rewrite(line, line.replace("Before", "Before `src/gone/before-a-note.c`"))
        result = self.check()
        self.assertIn(f"{GOALS}:{number}: src/gone/before-a-note.c", result.stderr)

    def test_a_note_does_not_join_the_text_around_it(self):
        # Removing the note must not glue the path before it to the one after it.
        line = ("Before *(Superseded 2026-12-17: was `src/gone/in-a-note-mid-line.c` (old) "
                f"`src/gone/x.c`)* after `{HERE}`.")
        new = f"src/gone/left.c*(Superseded 2026-12-17: x)*{HERE}"
        number = self.rewrite(line, new)
        result = self.check()
        self.assertEqual(result.stderr.splitlines()[1:],
                         [f"  {GOALS}:{number}: src/gone/left.c, which is not in the tree"])

    def test_a_heading_or_a_note_inside_a_fence_changes_nothing(self):
        for line in (f"After the backtick fence `{HERE}` is still read.",
                     f"After the tilde fence `{HERE}` is still read."):
            with self.subTest(line=line):
                self.setUp()
                self.fails_on(line, "src/gone/after-a-fence.c")

    def test_a_note_marker_inside_a_code_span_is_not_a_note(self):
        result = self.other("The form is `*(Superseded 2026-12-17: …` and `src/gone/after-a-span.c`.")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/gone/after-a-span.c"), result.stderr)

    def test_a_no_break_space_line_does_not_end_a_note(self):
        # CommonMark counts only spaces and tabs as blank, so the note's paragraph goes on.
        result = self.other("*(Superseded 2026-12-17: old\n\u00a0\nsrc/gone/in-the-note.c)*")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_comment_block_ends_a_note(self):
        result = self.other("*(Superseded 2026-12-17: never closed\n<!-- a comment -->\n"
                            "After `src/gone/after-a-comment-note.c`.")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/gone/after-a-comment-note.c", 7), result.stderr)

    NESTED = ("starts a heading, code fence, HTML block or comment indented or after a list "
              "or block-quote marker; start each at column 0 on a line of its own")

    def refused(self, body, number, reason):
        """Make OTHER hold `body` from line 5 and require the check to refuse it."""
        result = self.other(body)
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn(f"{OTHER}: line {number} {reason}", result.stderr)

    def test_a_block_start_indented_or_after_a_marker_is_refused(self):
        # GitHub ends such a block with its list item or block quote; the check
        # reads lines one at a time, so it refuses the start rather than guess.
        for body, number in (("- <div>\n  ## Superseded\nsrc/gone/x.c", 5),
                             ("- a\n  ## Superseded\nsrc/gone/x.c", 6),
                             ("- ```\n  code\n  ```\nsrc/gone/x.c", 5),
                             ("- a\n\n  <!-- c\nsrc/gone/x.c", 7),
                             ("  ```\ncode\n  ```", 5), ("  ## h", 5), ("   <!-- c", 5),
                             ("> # h", 5), ("1. ~~~", 5), ("- > <!-- c", 5)):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, number, self.NESTED)

    def test_paragraph_text_in_a_list_item_or_a_block_quote_is_read(self):
        result = self.other("- item cites `src/gone/in-an-item.c`\n> and `src/gone/in-a-quote.c`\n"
                            "  lazy `src/gone/lazy.c`\n\n  continued `src/gone/continued.c`")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [self.cited("src/gone/in-an-item.c", 5),
                         self.cited("src/gone/in-a-quote.c", 6), self.cited("src/gone/lazy.c", 7),
                         self.cited("src/gone/continued.c", 9)])

    def test_a_note_opens_in_paragraph_text_only(self):
        # A marker in a heading, in indented code, after a backslash or inside
        # a code span that runs over two lines is text GitHub shows.
        for body, number, gone in (
                ("## *(Superseded 2026-12-17: old)\nsrc/gone/in-a-heading.c", 6, "in-a-heading.c"),
                ("Text.\n\n    *(Superseded 2026-12-17: code\nsrc/gone/after-code.c", 8, "after-code.c"),
                ("Text.\n\n    code\n    *(Superseded 2026-12-17: more\nsrc/gone/after-code.c", 9,
                 "after-code.c"),
                ("\\*(Superseded 2026-12-17: old) src/gone/escaped.c", 5, "escaped.c"),
                ("see `a *(Superseded 2026-12-17: b\nc` src/gone/after-a-span.c", 6, "after-a-span.c")):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(self.cited("src/gone/" + gone, number), result.stderr)

    def test_a_note_on_a_continuation_line_still_opens(self):
        for first, continued in (("- step", "      *(Superseded 2026-12-17: old) src/gone/in-note.c"),
                                 ("Text", "    *(Superseded 2026-12-17: old) src/gone/in-note.c")):
            with self.subTest(first=first):
                self.setUp()
                result = self.other(first + "\n" + continued + "\n\nsrc/gone/after-it.c")
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [self.cited("src/gone/after-it.c", 8)])

    def test_a_code_span_runs_over_the_lines_of_one_paragraph_only(self):
        # The backtick of another list item, or of another paragraph, closes nothing.
        for body, number in (("- `a\n- [l](gone.md) `", 6), ("> `a\n\n> [l](gone.md) `", 7),
                             ("`a\n## h\n[l](gone.md) `", 7), ("`a\n\n[l](gone.md) `", 7),
                             ("`a\n> [l](gone.md) `", 6)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:{number}: link to gone.md, which is not in the tree"])

    def test_a_code_span_pairs_runs_of_equal_length_only(self):
        # A run of another length in between is content; an escaped backtick
        # is no run at all.
        # The marker is left open, so the next line shows whether it was read.
        for body in ("``a ` *(Superseded 2026-12-17: n ` b``\nsrc/gone/after-span.c",
                     "a \\`b` *(Superseded 2026-12-17: n ` c\nsrc/gone/after-escaped.c"):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(self.cited("src/gone/after-" + ("span" if "``" in body else "escaped")
                                         + ".c", 6), result.stderr)

    def test_a_code_span_covers_the_whole_of_its_later_lines(self):
        for body, number in ("`a\nb *(Superseded 2026-12-17: n\nc` src/gone/after-a-span.c", 7), \
                             ("`a\n*(Superseded 2026-12-17: n c` src/gone/after-a-span.c", 6), \
                             ("> `a *(Superseded 2026-12-17: b\n> c` src/gone/after-a-quote-span.c", 6):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(self.cited("src/gone/after-a-span.c" if "quote" not in body
                                         else "src/gone/after-a-quote-span.c", number), result.stderr)

    def test_a_marker_inside_link_text_is_not_a_note(self):
        # GitHub shows it as the text of a link.
        for body in ("[*(Superseded 2026-12-17: old](gone.md)\nsrc/gone/after-link-text.c",
                     "![*(Superseded 2026-12-17: old](gone.md)\nsrc/gone/after-image-text.c",
                     "[[nested *(Superseded 2026-12-17: old](gone.md)\nsrc/gone/after-link-text.c"):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(f"{OTHER}:5: link to gone.md, which is not in the tree", result.stderr)
                self.assertEqual(self.problems(result)[-1].split(": ", 1)[1].split(",")[0],
                                 "src/gone/" + ("after-image-text.c" if "image" in body
                                                else "after-link-text.c"))

    def test_an_escaped_bracket_is_not_link_text(self):
        self.assertEqual(self.other("a \\[ *(Superseded 2026-12-17: old\nsrc/gone/in-the-note.c")
                         .returncode, 0)

    def test_indented_code_is_read(self):
        result = self.other("To reproduce:\n\n    python3 scripts/perf/gone.py --set a=b\n"
                            "        --output specs/gone.json")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [f"{OTHER}:7: scripts/perf/gone.py, which is not in the tree",
                                                 f"{OTHER}:8: specs/gone.json, which is not in the tree"])

    def test_a_comment_inside_a_line_of_text_is_refused(self):
        self.refused("a <!-- *(Superseded 2026-12-17: hidden --> b\nsrc/gone/x.c", 5,
                     "holds raw HTML, a setext heading or a carriage return")

    def test_a_marker_before_a_span_on_its_line_opens_a_note(self):
        for body in ("*(Superseded 2026-12-17: open `a` src/gone/in-note.c\nsrc/gone/next-line.c",
                     "`a`*(Superseded 2026-12-17: n) `src/gone/in-note.c`"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_a_note_is_blanked_in_place(self):
        # Offsets after a note keep their meaning, so a code span there hides
        # nothing but itself.
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import check_spec_paths
        note = "*(Superseded 2026-12-17: n)*"
        original = "before " + note + " after `x`"
        number, kept, fenced, spans = next(check_spec_paths.prose(original + "\n"))
        self.assertEqual((number, fenced), (1, False))
        self.assertEqual(spans, [(original.index("`"), original.rindex("`") + 1)])
        self.assertEqual(kept, "before " + " " * len(note) + " after `x`")

    def test_a_note_is_blanked_where_it_stands(self):
        # Offsets after a note must keep their meaning: the code span that
        # follows hides nothing but itself.
        result = self.other("*(Superseded 2026-12-17: n)* `a` [l](gone.md)")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [f"{OTHER}:5: link to gone.md, which is not in the tree"])

    def test_a_link_that_runs_over_two_lines_is_refused(self):
        # Lines are read one at a time, so a link split over two cannot be.
        for body, reason in (
                ("[a](\ngone.md)", "opens a link it does not close; write a link's brackets, "
                                    "target and title on one line"),
                ("[a](gone.md\n\"t\")", "opens a link it does not close; write a link's brackets, "
                                          "target and title on one line"),
                ("[a](b(c)", "opens a link it does not close; write a link's brackets, target and "
                             "title on one line"),
                ("[plan]:\ngone.md", "names a reference without its target; write a definition on one line")):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, 5, reason)

    def test_what_is_not_a_split_link_is_not_refused(self):
        # Each text closes what it opens on its line; the first three are links.
        for text in ("[a](gone.md)", "[plan]: gone.md", "[a](<b(c).md>)", "[a](see the next section)",
                     "`a[b](c`", "\\](unclosed", "[a] \n(b)", "    [plan]:", "[plan]: gone.md (t)"):
            with self.subTest(text=text):
                self.setUp()
                result = self.other(text)
                self.assertIn(result.returncode, (0, 1), result.stderr)
                self.assertEqual("link to" in result.stderr, text in ("[a](gone.md)", "[plan]: gone.md",
                                                                     "[a](<b(c).md>)",
                                                                     "[plan]: gone.md (t)"), text)

    def test_raw_html_setext_and_carriage_returns_are_refused(self):
        for body, number in (("<div>\n\n## Superseded\n\n</div>", 5), ("Live\n====", 6),
                             ("text\n<source>\n## Superseded\nsrc/gone/x.c", 6),
                             ("---\n<custom-tag>\n## Superseded\nsrc/gone/x.c", 6),
                             ('<a title=">">\n## Superseded\nsrc/gone/x.c', 5),
                             ("<!-- note --> See src/gone/x.c here.", 5),
                             ("```\r\ncode\r\n```\r\nSee [the plan](gone.md) here.", 5)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(f"{OTHER}: line {number} holds raw HTML, a setext heading or "
                              "a carriage return", result.stderr)

    def test_a_comment_ends_at_its_closer(self):
        self.fails_on(f"After the comment `{HERE}` is read.", "src/gone/after-a-comment.c")

    # Citations that do not resolve.

    def test_a_missing_path_reports_its_file_line_and_name(self):
        result = self.other("See `src/backend/nope.c` here.")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, "\n".join([
            "spec paths: citations that do not resolve, or exceptions without a citation:",
            "  " + self.cited("src/backend/nope.c")]) + "\n")

    def test_each_root_directory_is_checked(self):
        for path in (".github/workflows/gone.yml", ".githooks/gone", "contrib/gone",
                     "doc/gone.sgml", "src/gone",
                     "core/gone", "scripts/gone.py", "specs/gone.md", "config/gone"):
            with self.subTest(path=path):
                self.setUp()
                result = self.other(f"See `{path}`.")
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(self.cited(path), result.stderr)

    def test_paths_inside_a_fence_are_citations(self):
        number = self.rewrite(LOOP, LOOP + "\npython3 scripts/gone.py")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number + 1}: scripts/gone.py", result.stderr)

    def test_a_bare_crate_suffix_inside_a_shell_loop_is_reported(self):
        # It reads as a repository-rooted path, so a spec writes "./src/lib.rs".
        number = self.rewrite(LOOP, LOOP.replace("./src/lib.rs", "src/lib.rs"))
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: src/lib.rs", result.stderr)

    def test_an_old_top_level_directory_is_reported(self):
        result = self.other("Was `core/Cargo.toml`.")
        self.assertIn(self.cited("core/Cargo.toml"), result.stderr)

    def test_a_path_below_a_file_is_reported(self):
        result = self.other(f"`{HERE}/x`")
        self.assertIn(self.cited(HERE + "/x"), result.stderr)

    def test_trailing_full_stops_and_slashes_are_not_part_of_a_path(self):
        self.assertEqual(self.other(f"End of a sentence: {HERE}. A directory: `src/test/`.")
                         .returncode, 0)

    # Links.

    def test_a_link_to_a_missing_file_is_reported(self):
        result = self.other("See [that](gone.md#anchor).")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1],
                         f"  {OTHER}:5: link to gone.md, which is not in the tree")

    def test_every_link_form_is_checked(self):
        for link, target in (('[a](gone.md "t")', "gone.md"), ("[a](gone.md 't')", "gone.md"),
                             ("[a](gone.md (t))", "gone.md"), ("[a]( gone.md )", "gone.md"),
                             ("[a](<gone a.md>)", "gone a.md"), ("[a](gone.md?x=1)", "gone.md"),
                             ("[a](g%6Fne.md)", "gone.md"), ("[plan]: gone.md", "gone.md"),
                             ("   [plan]: gone.md 'why'", "gone.md"),
                             ("[plan]: <gone a.md>", "gone a.md")):
            with self.subTest(link=link):
                self.setUp()
                result = self.other(link)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(result.stderr.splitlines()[-1],
                                 f"  {OTHER}:5: link to {target}, which is not in the tree")

    def test_what_is_not_a_link_is_not_checked(self):
        for text in ("    [plan]: gone.md", "[plan]: gone.md trailing words", "[^1]: gone.md",
                     "`handlers[kind](gone)`", "[a](HTTPS://example.invalid/gone.md)",
                     "[a](#gone)"):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(self.other(text).returncode, 0, text)

    def test_a_link_in_a_fence_is_code(self):
        self.assertEqual(self.other("```\n[a](gone.md)\n```").returncode, 0)

    def test_a_link_to_a_directory_resolves(self):
        self.assertEqual(self.other("See [the sources](../../src/backend/access/lakehouse).")
                         .returncode, 0)

    # Exceptions.

    def test_an_exception_with_no_citation_left_is_reported(self):
        self.change({GOALS: SPECS_TEXT.replace(" `config/infra`,", "")})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1], "  exception no longer used, remove it: "
                         "config/infra (a configuration and infrastructure revision, "
                         "not a repository path)")

    def test_each_exception_matches_its_own_citations_only(self):
        for path in ("config/credentials/extra", "config/infrastructure", "src/datafusionx/y",
                     "src/backend/access/lakehouse/core/targets/x", "scripts/target/report.md",
                     "specs/icebergs", "specs/lakehouse/retro/mNo.md",
                     "src/test/isolation/lakehouse/x"):
            with self.subTest(path=path):
                self.setUp()
                result = self.other(f"`{path}`")
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(self.cited(path), result.stderr)

    def test_an_exception_does_not_excuse_a_missing_link(self):
        self.assertEqual(self.other("See [credentials](config/credentials).").returncode, 1)

    # The check itself.

    def test_a_repository_without_specs_is_reported(self):
        empty = self.root / "empty"
        empty.mkdir()
        subprocess.run(["git", "init", "-q", "-b", "main", str(empty)], check=True)
        (empty / "README.md").write_text("x\n")
        subprocess.run(["git", "-C", str(empty), *IDENTITY, "add", "-A"], check=True)
        subprocess.run(["git", "-C", str(empty), *IDENTITY, "commit", "-q", "-m", "empty"],
                       check=True)
        result = self.check(empty)
        self.assertEqual(result.returncode, 2)
        self.assertIn("no spec files under specs/lakehouse/", result.stderr)

    def test_a_directory_outside_any_repository_is_reported(self):
        with tempfile.TemporaryDirectory() as plain:  # outside the fixture's repository
            (Path(plain) / SPECS).mkdir(parents=True)
            result = self.check(plain)
        self.assertEqual(result.returncode, 2)
        self.assertIn("git ls-files failed", result.stderr)

    def test_a_spec_that_is_not_utf8_is_reported(self):
        self.change({OTHER: b"# Other\n\n\xff\xfe\n"})
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertIn(f"{OTHER} cannot be read as UTF-8 text", result.stderr)

    def test_a_tracked_spec_missing_from_the_work_tree_is_reported(self):
        (self.root / OTHER).unlink()
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertIn(f"{OTHER} cannot be read", result.stderr)

    def test_an_uncommitted_path_is_not_in_the_tree(self):
        self.write({OTHER: "# Other\n\nText.\n\nSee `src/backend/uncommitted.c`.\n"})
        (self.root / "src/backend/uncommitted.c").write_text("x\n")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/backend/uncommitted.c"), result.stderr)

    def test_the_repositorys_specs_resolve(self):
        result = subprocess.run([sys.executable, "-B", str(CHECK)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("citations resolve (8 exceptions in use)", result.stdout)


if __name__ == "__main__":
    unittest.main()
