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
[^1] a footnote reference, not a link target.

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

    NESTED = ("starts a heading, code fence, HTML block, comment or block quote indented or "
              "after a list or block-quote marker; start each at column 0 on a line of its own")

    def refused(self, body, number, reason):
        """Make OTHER hold `body` from line 5 and require the check to refuse it."""
        result = self.other(body)
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn(f"{OTHER}: line {number}: {reason}", result.stderr)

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
        number, kept, kind, spans = next(check_spec_paths.prose(original + "\n"))
        self.assertEqual((number, kind), (1, "text"))
        self.assertEqual(spans, [(original.index("`"), original.rindex("`") + 1)])
        self.assertEqual(kept, "before " + " " * len(note) + " after `x`")

    def test_a_block_ends_a_paragraph_between_lines_that_carry_a_span(self):
        # GitHub pairs no backticks across these, so the first line's is literal
        # and the link is live.
        for body, number in (("text `a\n***\n[l](gone.md) `", 7), ("text `a\n___\n[l](gone.md) `", 7),
                             ("> text `a\n> ***\n> [l](gone.md) `", 7),
                             ("text `a\n| h | k |\n|---|---|\n| [l](gone.md) | b ` |", 8),
                             ("text `a\nh | k\n---|---\n[l](gone.md) | b `", 8),
                             ("> `a\n>\n> [l](gone.md) b`", 7),
                             ("- a `x\n-\n[l](gone.md) `", 7), ("text `a\n01. [l](gone.md) `", 6),
                             ("text `a\n1. [l](gone.md) `", 6), ("text `a\n- [l](gone.md) `", 6),
                             ("> text `a\n>           \n> [l](gone.md) b`", 7),
                             ("text `a\n> [l](gone.md) b`", 6), ("- item `a\n> [l](gone.md) b`", 6),
                             ("- a `x\n  - b [l](gone.md) `", 6)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:{number}: link to gone.md, which is not in the tree"])

    def test_what_does_not_end_a_paragraph(self):
        # A link reference definition, an ordered item with another number, an
        # indented line and a lazy line continue the paragraph: the link is
        # inside its code span.
        for body in ("text `a\n[r]: http://example.invalid\n[l](gone.md) `",
                     "text `a\n|---|---|\n[l](gone.md) b`",
                     "text `a\n    [l](gone.md) b`",
                     "> text `a\nlazy\n> [l](gone.md) b`",
                     "> text `a\n[l](gone.md) b`",
                     # A line indented past a quote marker continues the paragraph too, as lazy text.
                     "> text `a\n>     [l](gone.md) b`", "> text `a\n>      [l](gone.md) b`",
                     "> text `a\n     [l](gone.md) b`"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_a_marker_in_a_span_that_runs_past_a_line_is_not_a_note(self):
        # Each second line continues the paragraph, so the span closes on it.
        for body, number in (("text `a *(Superseded 2026-12-17: n\n2. b` src/gone/after-span.c", 6),
                             ("text `a *(Superseded 2026-12-17: n\n10. b` src/gone/after-span.c", 6),
                             ("text `a *(Superseded 2026-12-17: n\n[r]: http://example.invalid\nb` src/gone/x.c", 7),
                             ("text `a *(Superseded 2026-12-17: n\n    b` src/gone/after-span.c", 6)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [self.cited("src/gone/x.c" if "x.c" in body else "src/gone/after-span.c",
                                             number)])

    def test_link_brackets_may_open_on_an_earlier_line(self):
        result = self.other("See [a\n*(Superseded 2026-12-17: x] b](gone.md) src/gone/hidden.c")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result),
                         [self.cited("src/gone/hidden.c", 6),
                          f"{OTHER}:6: link to gone.md, which is not in the tree"])
        # Closed on its own line, or in a paragraph that ended: no link text is carried.
        for body in ("See [a](#x)\n*(Superseded 2026-12-17: n) `src/gone/in-note.c`",
                     "See [a]\n*(Superseded 2026-12-17: n) `src/gone/in-note.c`",
                     "See [a\n\n*(Superseded 2026-12-17: n) src/gone/in-note.c"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_code_past_a_marker_opens_no_note(self):
        # Four spaces or more past the marker make the line code inside the item
        # or the quote, and what follows is visible.
        for first in ("-     *(Superseded 2026-12-17: sample", ">     *(Superseded 2026-12-17: sample",
                      "10.      *(Superseded 2026-12-17: sample"):
            with self.subTest(first=first):
                self.setUp()
                result = self.other(first + "\nlive src/gone/dead.c")
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [self.cited("src/gone/dead.c", 6)])
        # One space fewer: the marker is paragraph text, and its note stands.
        for body in ("-    *(Superseded 2026-12-17: sample\ncontinued\nlive src/gone/dead.c",
                     ">    *(Superseded 2026-12-17: sample\n> continued\nlive src/gone/dead.c"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_long_reference_label_cannot_hide_a_link(self):
        # cmark-gfm counts UTF-8 bytes. Both renderers expose the link
        # after 1001 ASCII characters. Keep the shorter boundary usable.
        for label in ("x" * 1001, "\U0001f600" * 251):
            with self.subTest(size=len(label)):
                self.setUp()
                self.refused("[" + label + "]: #a`\\\n`[y](gone.md)`", 5,
                             "a reference label exceeds 999 UTF-8 bytes; shorten the label")
        self.assertEqual(self.other("[" + "x" * 999 + "]: gone.md\\").returncode, 1)

    def test_extra_target_keeps_the_paragraph(self):
        # The additional citation must leave the original text in place.
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import check_spec_paths as reader
        text = "[r]: missing.md\\\n[y][r] and [z](other.md)"
        lines = list(reader.prose(text))
        self.assertEqual([line for _, line, kind, _ in lines if kind == "text"],
                         text.splitlines())
        self.assertEqual(list(reader.citations(lines)),
                         [(1, "link", "missing.md\\"), (2, "link", "other.md")])
        self.assertEqual(self.other("## Superseded\n\n[r]: missing.md\\\n\n"
                                    "## Current\n\n[y][r]").returncode, 1)

    def test_literal_backslash_at_end_of_reference_destination(self):
        # GitHub GFM renders the bare trailing backslash as %5C (SP23).
        for prefix in ("", "> ", "- "):
            for suffix in ("", "  ", ' "title"', '\t"title"'):
                with self.subTest(prefix=prefix, suffix=suffix):
                    self.setUp()
                    result = self.other(prefix + "[r]: gone.md\\" + suffix + "\n\n[y][r]")
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertEqual(self.problems(result),
                                     [f"{OTHER}:5: link to gone.md\\, which is not in the tree"])

    def test_a_blank_line_separates_a_title_from_a_reference(self):
        # cmark-gfm and markdown-it show a separate paragraph after the blank.
        for title in ('"Just a title."', "(An aside.)"):
            result = self.other("[r]: gone.md\n\n" + title)
            self.assertEqual(self.problems(result),
                             [f"{OTHER}:5: link to gone.md, which is not in the tree"])
        self.assertEqual(self.other('[r]: #ok\n"An aside." More text.').returncode, 0)
        self.assertEqual(self.other("[^]: gone.md\n\n[y][^]").returncode, 1)

    def test_special_labels_keep_the_original_paragraph_boundaries(self):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import check_spec_paths as reader
        for prefix in ("", "> ", "- "):
            for label in (" ", "\t", "^"):
                with self.subTest(prefix=prefix, label=label):
                    text = f"{prefix}[{label}]: gone.md"
                    rows = list(reader.prose(text))
                    kinds = [kind for _, _, kind, _ in rows if kind != "extra"]
                    self.assertEqual(kinds, ["text" if label == "^" else "definition"])
                    want = [(1, "link", "gone.md")] if label == "^" else []
                    self.assertEqual(list(reader.citations(rows)), want)
                    self.setUp()
                    self.refused(text + "`\n`[y](gone.md)`", 5,
                                 "a backtick or note marker beside a blank or caret-only label")

        # The second target must be reported once even when prose is retired.
        for prefix in ("", "## Superseded\n\n"):
            text = prefix + "[^]: #ok\n[r]: gone.md\n\n## Current\n\n[y][r]"
            self.assertEqual(list(reader.citations(reader.prose(text))),
                             [(text.count("\n", 0, text.index("[r]:")) + 1, "link", "gone.md")])

    def test_whitespace_is_not_a_reference_label(self):
        # GitHub GFM shows this as a paragraph (SP25). The note retires its link.
        for label in (" ", "  ", "\t"):
            with self.subTest(label=label):
                self.setUp()
                result = self.other(f"[{label}]: x\n*(Superseded 2026-12-01: [a](gone.md))*")
                self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.other("[ ]: x\n[y](gone.md)").returncode, 1)
        self.assertEqual(self.other("[ r ]: gone.md\n[y][r]").returncode, 1)

    def test_an_inactive_link_cannot_consume_another_links_title(self):
        # cmark-gfm and markdown-it both show the link inside the apparent title.
        for prefix in (r'[x\]', r'\[x]', '[outer [inner](#ok)]'):
            with self.subTest(prefix=prefix):
                self.setUp()
                result = self.other(prefix + r'(#\ "[link](gone.md)")')
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:5: link to gone.md, which is not in the tree"])

    def test_a_link_target_may_hold_balanced_parentheses(self):
        # CommonMark balances the parentheses of a target, nested up to 32 deep.
        # Round 2 of the review found that one pair was read and a nested one
        # missed, so such a link was never checked.
        for text, target in (("[a](go(ne).md)", "go(ne).md"), ("[a](<go(ne).md>)", "go(ne).md"),
                             ("[a](go(ne)(o).md)", "go(ne)(o).md"), ("[r]: go(ne).md (why)", "go(ne).md"),
                             ('[a](go(ne).md "t")', "go(ne).md"),
                             ("[a](go((ne)).md)", "go((ne)).md"),
                             ("[a](go(((ne))x).md) y", "go(((ne))x).md"),
                             ("[r]: go((ne)).md (why)", "go((ne)).md"),
                             ('[a](go((ne)).md "t (x)")', "go((ne)).md"),
                             ("[a](go(ne).md (t x))", "go(ne).md"),
                             ("[a](go(ne).md (t \\(x\\)))", "go(ne).md"),
                             ("[a](go" + "(" * 32 + "x" + ")" * 32 + ".md)",
                              "go" + "(" * 32 + "x" + ")" * 32 + ".md")):
            with self.subTest(text=text):
                self.setUp()
                result = self.other(text)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:5: link to {target}, which is not in the tree"])
        # A bare parenthesis ends the target.
        result = self.other("[a](go).md)")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [f"{OTHER}:5: link to go, which is not in the tree"])
        # A target that leaves a parenthesis open is refused rather than guessed at.
        self.refused("[a](go(ne.md)", 5, "opens a link it does not close; write a link's brackets, "
                                          "target and title on one line")
        self.refused("[a](go((ne).md)", 5, "opens a link it does not close; write a link's brackets, "
                                          "target and title on one line")
        # Deeper than CommonMark balances: no link in GitHub, and none is read.
        deep = "[a](go" + "(" * 33 + "x" + ")" * 33 + ".md)"
        self.assertEqual(self.other(deep).returncode, 0)
        # A backslash escapes the character after it: in a target, where the check
        # used to keep it and look the path up with the backslash in it, and in a
        # title, where a title with an escaped quote made the link neither read
        # nor refused. Inside angle brackets an escaped bracket does not end the
        # target, as in CommonMark. An empty bracketed target is no citation.
        for text, target in (("[a](go\\(ne\\).md)", "go(ne).md"), ("[a](<go\\(ne\\).md>)", "go(ne).md"),
                             ('[a](go(ne).md "t \\"x")', "go(ne).md"), ("[a](go(ne).md 't \\'x')", "go(ne).md"),
                             ('[a](go(ne).md (t x))', "go(ne).md"),
                             ('[r]: go(ne).md "t \\"x"', "go(ne).md"), ("[a](<a\\>b.md>)", "a>b.md"),
                             ("[a](<go\\>ne.md>)", "go>ne.md")):
            with self.subTest(text=text):
                self.setUp()
                result = self.other(text)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:5: link to {target}, which is not in the tree"])
        for text in ("[a](<>)", "[r]: <>\n\n[l][r]", "[a](<a\\>)", "[a](<a\\>b.md> c)"):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(self.other(text).returncode, 0, text)
        # A parenthesized title holds no parenthesis, as markdown-it reads it: with one in
        # it the link is no link in GitHub, and none is read.
        for text in ("[a](go(ne).md (t (x)))", "[a](go(ne).md (t) (x))", "[r]: go(ne).md (t (x))\n\n[l][r]"):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(self.other(text).returncode, 0, text)
        # A bare target may hold a `>` or a `<` after its first character, as in CommonMark.
        # The pattern #434 merged left such a link unread, so a dead one passed.
        for text, target in (("[a](go>ne.md)", "go>ne.md"), ("[a](go<ne.md)", "go<ne.md"),
                             ("[a](>ne.md)", ">ne.md"), ("[a](go<b>ne.md)", "go<b>ne.md"),
                             ("[a](go<md) a > b", "go<md"), ('[a](go.md "t <) x> (y")', "go.md"),
                             ('[a](go.md "t > (y")', "go.md"), ("[a](<a\tb.md>)", "a\tb.md"),
                             ("[a](a\u00a0b.md)", "a\u00a0b.md"),
                             ("[r]: go>ne.md (why)", "go>ne.md"),
                             ('[a](go>ne.md "t > x")', "go>ne.md")):
            with self.subTest(text=text):
                self.setUp()
                result = self.other(text)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:5: link to {target}, which is not in the tree"])
        # A bare target may not begin with `<`: GitHub reads no link there, and none is read.
        self.assertEqual(self.other("[a](<go>ne.md)").returncode, 0)
        # An angle target runs to its `>`: a parenthesis in it is not the link's own, and a
        # link that fails after it is no link.
        self.assertEqual(self.other("[a](<x(y> z)").returncode, 0)
        # Inside angle brackets a parenthesis is part of the target, balanced or not.
        for text, target in (("[a](<go(ne.md>)", "go(ne.md"), ("[a](<go)ne.md>)", "go)ne.md")):
            with self.subTest(text=text):
                self.setUp()
                result = self.other(text)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result),
                                 [f"{OTHER}:5: link to {target}, which is not in the tree"])
        # A title that opens on the line and does not close there runs over two lines, however
        # the parentheses after it balance: the line is refused. Two backslashes before the
        # `]` do not escape it. A definition's title that opens on its line is refused too.
        for text in ("[a](gone.md 'title", "[a](<))> '> (t (x)))", '[a](gone.md "title',
                     '[a\\\\](gone.md "t)'):
            self.refused(text, 5, "opens a link it does not close; write a link's brackets, "
                                  "target and title on one line")
        self.refused('[r]: gone.md "t\nx"', 5, "the title of a link reference definition runs "
                                                "over two lines; write the definition on one line")
        # A backtick inside the target or title of a link or image is part of the link in
        # GitHub, and the check would read it as a code span's delimiter: the line is refused.
        for text in ("[a](go`ne.md)", "[a](go`ne.md) `x`", '[a](go(ne).md "t ` x")', "![a](go`ne.md)",
                     '[a](go`ne.md "t \\"x")', "`[a](go`ne.md)`", "[` [b](a`b.md \"t`x\")"):
            self.refused(text, 5, "holds a backtick inside the target or title of a link or image")
        # In angle brackets the tag finder refuses the line first, with its own message.
        self.refused("[a](<go`ne.md>) `x`", 5, "holds a backtick inside an HTML tag or an autolink")
        # With its code spans blanked, the line looks like a link only across the code:
        # GitHub reads no link there, and the line is refused.
        for text in ("](\\)` `)", "[a](go.md `x`)", "[a](`x` go.md)"):
            self.refused(text, 5, "holds a code span inside a link")
        # A link that is not whole on its line may run on over the line's end in GitHub, a
        # title over two lines, which reads a backtick after its "(" as part of the link.
        # This check paired that backtick with one on a later line, and the span blanked the
        # lines between: a link to a path not in the tree went unreported (2026-12-20). The
        # line is refused, whatever stands after the "("; a whole link is not.
        for text in ("[a](<)`> 't\nx') [l](gone.md) y `", "[a](<)`> 't\nx')\n[l](<>\"><c`> 't) word"):
            self.refused(text, 5, 'holds a backtick after the "(" of a link that does not '
                                  'close on the line')
        self.setUp()
        result = self.other("[a](gone.md) and `x`")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:5: link to gone.md, which is not in the tree"])

    def test_cells_in_a_table_row(self):
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import check_spec_paths
        for row, count in (("| a | b |", 2), ("a | b", 2), ("| a |", 1), ("|---|---|", 2), ("---|---", 2),
                           ("a \\| b | c", 2), ("| a | b | c |", 3), ("`a|b` | c", 3),
                           ("`a\\|b` | c", 2)):
            with self.subTest(row=row):
                self.assertEqual(check_spec_paths.cells_in(row), count)

    def test_a_one_column_table_is_a_table(self):
        # A header row with a pipe and a delimiter row of one cell begin a table, as in GitHub:
        # each cell is then a paragraph of its own, and a backtick string in one row pairs with
        # none in another. The check read the rows as one paragraph, and a backtick two rows
        # away blanked a live link (the fourth review of #449; the check before #434 read it
        # right). A note ends with its cell. A header row without a pipe begins no table.
        for body, number in (("`|\n---|\n[the plan](gone.md)|\n|`", 7),
                             ("|`\n|---\n[l](gone.md) `", 7),
                             ("`|\n---|\nx|` pre ` *(Superseded 2026-12-01: x\n|[a](gone.md)", 8)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                self.assertIn(f"{OTHER}:{number}: link to gone.md, which is not in the tree",
                              self.problems(result))
        result = self.other("h\n:-:\n[l](gone.md) `")
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:7: link to gone.md, which is not in the tree"])
        # A delimiter row with another number of cells than the header begins none either:
        # the lines stay one paragraph, and a code span runs over them.
        result = self.other("h | `x\n---|\n[l](gone.md) `")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_paragraph_is_read_inside_its_list_item_and_quotes(self):
        # Each body's first line opens a code span, or does not, as CommonMark has
        # it inside a list item, under quote markers, around a table or before
        # code. markdown-it settles each expectation. In the first bodies the span
        # does not close on the later line, so that line's link is live; in the
        # last three of them it does, and the check reads the link anyway, which
        # is the stricter side.
        for body, number in (
                             ('- text `a\n- [l](gone.md) `', 6),
                             ('1. text `a\n2. [l](gone.md) `', 6),
                             ('10. text `a\n2. [l](gone.md) `', 6),
                             ('- text `a\n2. [l](gone.md) `', 6),
                             ('> text `a\n2. [l](gone.md) `', 6),
                             ('> text `a\n0. [l](gone.md) `', 6),
                             ('- text `a\nlazy b\n- [l](gone.md) `', 7),
                             ('- text `a\n> [l](gone.md) `', 6),
                             ('- - text `a\n  2. [l](gone.md) `', 6),
                             ('- - text `a\n      ***\n  [l](gone.md) `', 7),
                             ('- - text `a\n      - b\n  [l](gone.md) `', 7),
                             ('- crit **v1 (off by default\n  until validated):**\n  | Signal | Threshold | Action |\n  |---|---|---|\n  | ratio | > 0.5 | [l](gone.md) |', 9),
                             ('- crit **v1 (off by `\n  until validated):**\n  | Signal | Threshold |\n  |---|---|\n  | ratio [l](gone.md) |', 9),
                             ('- a `x\n  b\n  | h | k |\n  |---|---|\n  | [l](gone.md) | b ` |', 9),
                             ('- a `x\n\n  | h | k |\n  |---|---|\n  | [l](gone.md) | b ` |', 9),
                             ('- text **v1\n\n  | Scale | setting |\n  | --- | --- |\n  | SF1 | [l](gone.md) |', 9),
                             ('- | `h | k |\n  |---|---|\n  | [l](gone.md) | b ` |', 7),
                             ('| `h | k |\n|---|---|\n| [l](gone.md) | b ` |', 7),
                             ('| h | k |\n|---|---|\n| `a | b |\n| [l](gone.md) | c ` |', 8),
                             ('- a `x\n-\n[l](gone.md) `', 7),
                             ('- text `a\n  ***\n  [l](gone.md) `', 7),
                             ('-     text `a\n  x [l](gone.md) `', 6),
                             ('>     text `a\n> x [l](gone.md) `', 6),
                             ('-     text `a\nlazy x [l](gone.md) `', 6),
                             ('text `a\n\n  text [l](gone.md) `', 7),
                             ('## h `x\ntext [l](gone.md) `', 6),
                             ('```\na`\n```\ntext [l](gone.md) `', 8),
                             ('- item\n\n      code `x\n  text [l](gone.md) `', 8),
                             ('   - item `a\nlazy\n    ```\nlive [l](gone.md) `', 8),
                             ('- item\n\n| a | b |\n|---|---|\n    code `a\n[l](gone.md) b`', 10),
                             ('- item\n\n## h\n\n    code `\n[l](gone.md) `', 10),
                             ('text\n>     text `a\n> [l](gone.md) `', 7),
                             ('[r]: <http://example.invalid/`x>\n[l](gone.md) y`', 6),
                             ('x\n\n===\n[l](gone.md)', 8),
                             ('x ``` y\n``a ` M`` b\ntext `a\n2. [l](gone.md) `', 8),
                             ('x ` y\n``a M`` b\ntext `a\n2. [l](gone.md) `', 8),
                             ('x `` y\n``a ` M`` b\ntext `a\n2. [l](gone.md) `', 8),
                             ('x ```` y\n``a ` M`` b\ntext `a\n2. [l](gone.md) `', 8),
                             ('`\ntext `a\n2. [l](gone.md) `', 7),
                             ('code M\n       ```\n``a ` M`` b\ntext `a\n2. [l](gone.md) `', 9),
                             ('x ``` y\n``a ` M`` b\ntext `a\n1. [l](gone.md) `', 8),
                             ('- ---\n    `\nword [l](gone.md) `', 7),
                             ('   - a `x\n    - b` [l](gone.md) `', 6),
                             ('- - a `x\n      - b [l](gone.md) `\n       10. M\n`a [y](gone2.md) M` b', 6),
                             ('- - a `x\n      - b [l](gone.md) `\n      10. M\n`a [y](gone2.md) M` b', 6),
                             ('>---\n     ``\n[l](gone.md)\n``', 7),
                             ('> ***\n     ``\n[l](gone.md)\n``', 7),
                             ('- `\n    -     ``\n[l](gone.md)\n``', 7),
                             ('-     a `\n  b` [l](gone.md)', 6),
                             ('- a `\n  * ***\n  b` [l](gone.md)', 7),
                             ('   + *(Superseded 2026-12-17: x\n    * ***\n  word [l](gone.md) `', 7),
                             ('- item\n\n  ---\n[l](gone.md)', 8),
                             ('- a `x\n---\n[l](gone.md) `', 7),
                             ('> a `x\n---\n[l](gone.md) `', 7),
                             ('| a ` [l](gone.md) | b ` |\n|---|---|\n| c | d |', 5),
                             ('> | h | k |\n> |---|---|\n> | a ` [l](gone.md) | b ` |', 7),
                             ('- | h | k |\n  |---|---|\n  | a ` [l](gone.md) | b ` |', 7),
                             ('+ `\nx \\` [l](gone.md) `', 6),
                             ('x ` \\\\` [l](gone.md) `', 5),
                             ('[l][r]\n\n- [r]: gone.md', 7),
                             ('> [r]: gone.md\n\n[l][r]', 5),
                             ('- [r]: `\n  [l](gone.md) `', 6),
                             ('> [r]: `\n> [l](gone.md) `', 6),
                             ('- - [r]: gone.md\n\n[l][r]', 5),
                             ('1. word\n word\n| h | k |\n   |---|---|\n | a ` [l](gone.md) | b ` |', 9),
                             ('| a [x](gone.md) | `bc` |\n|---|---|\n| c | d |', 5),
                             ('| h | k |\n|---|---|\n| *(Superseded 2026-12-17: x | [l](gone.md) `', 7),
                             ('[r]: gone2.md\nword\n"Just a `quote`." [l](gone.md)', 7),
                             ('>\n    x`\n[l](gone.md) `', 7),
                             ('   - a `x\n    ---\n[l](gone.md) `', 7),
                             ('- `a\n  ***\n  x [l](gone.md)\n    y `', 7),
                             ('[r]: gone2.md\n\n"Just a quote." [l](gone.md)', 7),
                             ('[l][r]\n>  [r]: gone.md', 6),
                             ('2. [l][r]\n    - [r]: gone.md', 6),
                             ('- - - [r]: gone.md\n\n[l][r]', 5),
                             ('*   \n      a `\n  [l](gone.md) b`', 7),
                             ('*\n\n    a `\n[l](gone.md) b`', 8),
                             ('> ---\n>     a `\n> [l](gone.md) `', 7),
                             ('  * 10. ` [l](gone.md)\n     1. ` word', 5),
                             ('  * 10. - ` [l](gone.md)\n         1. ` word', 5),
                             ('- 2. -[y](#a) ``\n    - [l](gone.md) `', 6),
                             ('``` [x](#inside) `\n` y\n``a \\``` b [l](gone.md) ``', 7),
                             ('``a \\``` [l](gone.md)', 5),
                             ('`a \\`` [l](gone.md)', 5),
                             ('`` \\``` [l](gone.md)', 5),
                             ('## Superseded\n\n[r]: gone.md\n\n## Current\n\n[the plan][r]', 7),
                             ('[the plan][r]\n\n## Superseded\n\n[r]: gone.md', 9),
                             ("`pg_temp_<the source's OID>` naming [l](gone.md) `", 5),
                             ("`<a b='c> x` word [l](gone.md) `", 5),
                             ('`<x` <i title="a>b"> [l](gone.md) `', 5),
                             ('`<x` *(Superseded 2026-12-17: y)* word [l](gone.md) `', 5),
                             ('<b>x</b> *(Superseded 2026-12-17: x)* and [l](gone.md)', 5),
                             ('*(Superseded 2026-12-17: x)* <b>y</b> and [l](gone.md)', 5),
                             ('<i title="\nx"> [l](gone.md)', 6),
                             ('<i title="\n\n[l](gone.md) `', 7),
                             ('<i title="\n## h\n\n[l](gone.md) `', 8),
                             ('<b>y</b>\n[l](gone.md) `', 6),
                             ('<i title="\n## h\n[l](gone.md) `', 7),
                             ('<i title="\n<!-- c -->\n[l](gone.md) `', 7),
                             ('-     - item\n\n  [l](gone.md) b`', 7),
                             ('-     - item\n\n      text `a\n[l](gone.md) b`', 8),
                             ('-     -     - x\n\n           text `a\n[l](gone.md) b`', 8),
                             ('10.     - item\n\n           text `a\n[l](gone.md) b`', 8),
                             ('-     - item\n\n      *(Superseded 2026-12-17: x\n[l](gone.md)', 8),
                             ('- a\n     - b\n\n      text `a\n[l](gone.md) b`', 9),
                             ('- a\n     - b\n\n      *(Superseded 2026-12-17: x\n[l](gone.md)', 9),
                             (' - a\n      - b\n\n       text `a\n[l](gone.md) b`', 9),
                             ('- a\n     - b\n          - c\n\n      text `a\n[l](gone.md) b`', 10),
                             ('-     \n\n      src/gone/x.c\n    text `a\n   [l](gone.md) b`', 9),
                             ('-     \n\n    text `a\n  [l](gone.md) b`', 8),
                             ('-     \n\n    [y](#a) b`\n  [l](gone.md)\ntext `a', 8),
                             ('-     \n\n  [l](gone.md)', 7),
                             ('-     \n  [l](gone.md)', 6),
                             ('*       - item\n  -      - item\n        `a [y](#a)\n      [l](gone.md) b`', 8),
                             ('-         - item\n  -     - x\n         *(Superseded 2026-12-17: x src/gone/x.c\n       word [l](gone.md) `', 8),
                             ('-         - item\n  -     - item\n        text `a\n[l](gone.md) b`', 8),
                             ('  10.  - item\n     - `a\n[l](gone.md) b`', 7),
                             ('  *   - item\n    2. word `a\ntext\n  [l](gone.md) `', 8),
                             ('  *   - item\n    - word `a\n [l](gone.md) `', 7),
                             ('   * 10. word ` word\n\t```\nword [l](gone.md) ` word', 7),
                             ('  10. word `a\n \t```\nword [l](gone.md) `', 7),
                             ('  10. word `a\n\t# h\nword [l](gone.md) `', 7),
                             ('  10. word `a\n     ```\nword [l](gone.md) `', 7),
                             ('  10. word\n\t[l](gone.md)', 6),
                             ('  10. word `a\n\ttext `\n[l](gone.md)', 7),
                             ('  10. word `a\n\t---\n[l](gone.md) `', 7),
                             ('- word\n    *   - item `a\n      10.  - ` b\n [l](gone.md) b`', 8),
                             ('- word\n  - b `a\n      9.  - ` b\n[l](gone.md) `', 8),
                             ('> `a [l](gone.md)\n>           \nword `', 5),
                             ('> `a [l](gone.md)\n>          \n> `a [y](#b) `', 5),
                             ('> *(Superseded 2026-12-17: x src/gone/x.c\n>          \n[l](gone.md)', 7),
                             ('> text `a\n>     `b [l](gone.md) `', 6),
                             ('> [l](gone.md)\n>     code [y](#a)\n> b`', 5),
                             ('10. a\n>  \n       text `a\n[l](gone.md) `', 8),
                             ('- a\n>\n[l](gone.md) `', 7),
                             ('- a\n>      \n  [l](gone.md)', 7),
                             ('  - a\n> b\n    [l](gone.md) b`', 7),
                             ('-  ---\n    word [l](gone.md) `\nword y `', 6),
                             ('- - ---\n    [l](gone.md) `', 6),
                             ('    - a `x\n     - b` [l](gone.md) `', 6),
                             ('   - a `x\n    -\n[l](gone.md) `', 7),
                             ('\n    <i title="`"> [l](gone.md)', 6),
                             ('*       - item\n  -      - item\n         [l](gone.md) b`\n      [y](#b) b`\n    text `a', 7),
                             ('10. a\n>        \n      [l](gone.md)', 7),
        ):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result)[-1],
                                 f"{OTHER}:{number}: link to gone.md, which is not in the tree")
        for body in (
                     '- text `a\n  2. [l](gone.md) `',
                     '10. text `a\n    [l](gone.md) `',
                     '- - text `a\n    2. [l](gone.md) `',
                     '- a `x\n| h | k |\n|---|---|\n| [l](gone.md) | b ` |',
                     'a `x\nh\n:-:\n[l](gone.md) `',
                     '- text `a\n      ## h\n  [l](gone.md) `',
                     'text `a\n    [l](gone.md) b`',
                     'text `a\n    ```\n[l](gone.md) b`',
                     'text `a\n    ## h\n[l](gone.md) b`',
                     '- text `a\n      code [l](gone.md) `',
                     '- | `h | k |\n  |---|---|\n  | x | y |\ntext `a\n[l](gone.md) b`',
                     '| h | k |\n|---|---|\n    code\ntext `a\n[l](gone.md) b`',
                     '| h | k |\n|---|---|\n- x `a\n  [l](gone.md) b`',
                     '| h | k |\n|---|---|\n***\ntext `a\n[l](gone.md) b`',
                     '| h | k |\n|---|---|\n> text `a\n> [l](gone.md) b`',
                     ' - - item\n\n    code\n     text `a\n[l](gone.md) b`',
                     '> text `a\n| h | k |\n|---|---|\n[l](gone.md) | b ` |',
                     'text `a\nh\n:-:\n[l](gone.md) b`',
                     '- a `x\n===\n[l](gone.md) `',
                     '> a `x\n===\n> [l](gone.md) `',
                     '- a `x\n  === x\n  [l](gone.md) `',
                     '- a `x\n  = =\n  [l](gone.md) `',
                     'x ` y\n``a ` M`` b\ntext `a\n2. [l](gone.md) `',
                     '| h | k |\n|---|---|\n| `a [l](gone.md) b` | c |',
                     '| `a [l](gone.md) b` | c |',
                     '| c | `a [l](gone.md) b` |',
                     'x \\\\` [l](gone.md) `',
                     '- a\n| h | k |\n|---|---|\n| a ` [l](gone.md) | b ` |',
                     '| h | k |\n> |-|-|\n| a ` [l](gone.md) | b ` |',
                     '| `a [l](gone.md) b` | k |\n|---|---|\n| c | d |',
                     '*\n    a `\n  [l](gone.md) b`',
                     '*\n   +\n    a `\n  [l](gone.md) b`',
                     '\n    [r]: gone.md\n\n[l][r]',
                     'a \\`` b ` %s ` d',
                     'a \\``` b `` %s `` d',
                     'a \\` b ` %s ` d',
                     '``a \\``` %s',
                     '  * 10. ` [l](gone.md)\n         word `',
                     '``a \\``` b [l](gone.md) ``',
                     '-    - item\n\n   text `a\n[l](gone.md) b`',
                     '-     - item\n\n  - b\n\n  text `a\n[l](gone.md) b`',
                     '> `a [l](gone.md)\n>     > text `a',
                     '> `a [l](gone.md)\n>     >> text `a',
                     '- a\n> q\n    text `a\n[l](gone.md) `',
                     "`<a b='c> %s d`",
                     '<i title="a>b"> `[l](gone.md) y`',
                     '< 3 items: `[l](gone.md) x`',
        ):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_shapes_this_check_cannot_read_are_refused(self):
        # The reading would depend on what the check does not track: the indentation of a
        # list item, a tab's width inside one, a block inside one. The line is refused rather
        # than guessed at.
        for body, line, reason in (
                ('   text `a\n2. x', 6, 'an ordered list item with a number other than 1'),
                ('- item\n\n      text\nlazy `a\n2. x', 9, 'an ordered list item with a number other than 1'),
                ('  text `a\n  | h | k |\n  |---|---|', 7, "a table's header row follows a paragraph line"),
                ('   text `a\n    x [l](gone.md) `', 6, 'a line indented four spaces or more'),
                ('> text `a\n    - b [l](gone.md) `', 6, 'a line indented four spaces or more that begins a block follows a paragraph line under a block quote'),
                ('> text `a\n    ## h [l](gone.md) `', 6, 'a line indented four spaces or more that begins a block follows a paragraph line under a block quote'),
                ('> `a\n    ```\n[l](gone.md) `', 6, 'a line indented four spaces or more that begins a block follows a paragraph line under a block quote'),
                ('> text `a\n      - b [l](gone.md) `', 6, 'a line indented four spaces or more that begins a block follows a paragraph line under a block quote'),
                ('> text `a\n      ```\n[l](gone.md) `', 6, 'a line indented four spaces or more that begins a block follows a paragraph line under a block quote'),
                ('- a\n\tb [l](gone.md)', 6, "a tab in the indentation of a list item's line"),
                ('-\ta [l](gone.md)', 5, "a tab in the indentation of a list item's line"),
                ('2. ` [l](gone.md)\n\t-  `a', 6, "a tab in the indentation of a list item's line"),
                ('1. `\n    -\t- [l](gone.md)', 6, "a tab in the indentation of a list item's line"),
                ('- word\n    <!-- c\n[l](gone.md)', 6, 'a heading, code fence, HTML block or comment inside a list item'),
                ('- - text\n      <!-- c `x -->\n  after [l](gone.md)', 6, 'a heading, code fence, HTML block or comment inside a list item'),
                ('- item\n\n    ```\n[l](gone.md)', 7, 'a heading, code fence, HTML block or comment inside a list item'),
                ('- item\n\n    <div>\n[l](gone.md)', 7, 'a heading, code fence, HTML block or comment inside a list item'),
                ('1. x\n    # h [l](gone.md)', 6, 'a heading, code fence, HTML block or comment inside a list item'),
                ('10. word\n    - |---|---|\n    ```\n    *(Superseded 2026-12-17: y\nword [l](gone.md)', 7, 'a heading, code fence, HTML block or comment inside a list item'),
                ('1) ---\n       `\n`', 5, 'a list item whose first line holds'),
                ('- -', 5, 'a list item whose first line holds'),
                ('- - ', 5, 'a list item whose first line holds'),
                ('1. word\n      + ```\n       - y', 6, 'a list item whose first line holds'),
                ('> \t``a ` [l](gone.md)` b`', 5, "a tab in the indentation of a list item's line"),
                ('> `a\n> \tb` [l](gone.md)', 6, "a tab in the indentation of a list item's line"),
                ('>\t``a ` [l](gone.md)` b`', 5, "a tab in the indentation of a list item's line"),
                ('>  1) ***', 5, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('>  - [l](gone.md)', 5, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> word\n>  > ```\n>  > [l](gone.md) `\n>  > ```', 6, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> `a\n>  > - [l](gone.md)', 6, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('>  `a [l](gone.md)\n>    > text `a', 6, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('>> [l](gone.md)', 5, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> > [r]: gone.md\n\n> > [l][r]', 5, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> `a [l](gone.md)\n>  >  > text `a', 6, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> >  > [l](gone.md)', 5, 'starts a heading, code fence, HTML block, comment or block quote indented or after a list or block-quote marker'),
                ('> 1)', 5, 'a block quote begins with a list item'),
                ('- a `x\n  ---', 6, 'a line of hyphens or of equals signs after a paragraph line'),
                ('> a `x\n> ---', 6, 'a line of hyphens or of equals signs after a paragraph line'),
                ('- - a `x\n    ---', 6, 'a line of hyphens or of equals signs after a paragraph line'),
                ('text `a\n2. b\n===', 7, 'a line of hyphens or of equals signs after a paragraph line'),
                ('+ *(Superseded 2026-12-17: x [l](gone.md)\n  -', 6, 'a line of hyphens or of equals signs after a paragraph line'),
                ('<i title="`"> [l](gone.md) `', 5, 'holds a backtick inside an HTML tag or an autolink'),
                ('<http://x.org/`> [l](gone.md) `', 5, 'holds a backtick inside an HTML tag or an autolink'),
                ('- x\n      <!-- c `x -->\n  [l](gone.md) `', 6, 'holds an HTML comment inside a paragraph'),
                ('> `a\n> <!-- c --> [l](gone.md) `', 6, 'starts a heading, code fence, HTML block, comment or block quote'),
                ('[r]: gone.md\n"t`"\n[l](gone.md) `', 6, 'the title of a link reference definition on the line after it'),
                ('- [r]: gone.md\n  "t`"\n  [l](gone.md) `', 6, 'the title of a link reference definition on the line after it'),
                ('> [r]: gone.md\n> "*(Superseded 2026-12-17: t"\n> [l](gone.md) `', 6, 'the title of a link reference definition on the line after it'),
                ('- [r]:\n  gone.md\n\n[l][r]', 5, 'names a reference without its target'),
                ('<img alt="*(Superseded 2026-12-17: x"> [l](gone.md)', 5, "a superseded note's marker inside an HTML tag"),
                ('<span title="*(Superseded 2026-12-17: x">t</span> `src/gone/x.c`', 5, "a superseded note's marker inside an HTML tag"),
                ('<b title="x *(Superseded 2026-12-17: y and [l](gone.md)', 5, "a superseded note's marker inside an HTML tag"),
                ('<a title="a>*(Superseded 2026-12-17: x b"> [l](gone.md)', 5, "a superseded note's marker inside an HTML tag"),
                ('<a title="a>b`"> [l](gone.md) `', 5, 'holds a backtick inside an HTML tag or an autolink'),
                ("<a title='a>b`'> [l](gone.md) `", 5, 'holds a backtick inside an HTML tag or an autolink'),
                ('<http://x.org/`> [l](gone.md) `', 5, 'holds a backtick inside an HTML tag or an autolink'),
                ("<img src='a`b'> [l](gone.md) `", 5, 'holds a backtick inside an HTML tag or an autolink'),
                ('<img alt="\n`"> [l](gone.md) `', 6, 'follows a line of its paragraph that ends inside an HTML tag'),
                ('<i title="\n*(Superseded 2026-12-17: x)"> [l](gone.md)', 6, 'follows a line of its paragraph that ends inside an HTML tag'),
                ('[l][r]\n>  [r]:\n gone.md', 6, 'names a reference without its target'),
                ('`<x` <i title="*(Superseded 2026-12-17: y"> word [l](gone.md) `', 5, "a superseded note's marker inside an HTML tag"),
                ('[r]: gone.md\n"Just a title."', 6, 'the title of a link reference definition on the line after it'),
        ):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 2, result.stdout)
                self.assertIn(f"{OTHER}: line {line}: {reason}", result.stderr)

    def test_a_note_ends_with_its_paragraph(self):
        # The line after the marker begins another block, so the note ends there.
        for second, number in (("***", 7), ("- - -", 7), ("___", 7), ("- x", 7), ("1. x", 7), ("*", 7),
                               ("> x", 7), ("| h | k |\n|---|---|", 8), ("## h", 7),
                               ("```\ncode\n```", 9)):
            with self.subTest(second=second):
                self.setUp()
                result = self.other("*(Superseded 2026-12-17: n\n" + second + "\nafter `src/gone/live.c`")
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [self.cited("src/gone/live.c", number)])
        # A fenced block after the marker is its own: the path in it is a citation.
        result = self.other("*(Superseded 2026-12-17: n\n```\nsrc/gone/live.c\n```")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [self.cited("src/gone/live.c", 7)])

    def test_a_marker_on_a_heading_line_opens_no_note(self):
        result = self.other("## *(Superseded 2026-12-17: n) `src/gone/heading.c`")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result), [self.cited("src/gone/heading.c", 5)])
        result = self.other("## See [that](gone.md)")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:5: link to gone.md, which is not in the tree"])

    def test_code_inside_a_list_item_opens_no_note(self):
        # Four columns past the item's content are code there: the marker in the
        # line is literal. Two columns past it are the item's paragraph text.
        for body, number in (("- item\n\n      *(Superseded 2026-12-17: sample\n        continued\n"
                              "after `src/gone/live.c`", 9),
                             ("- item\n\n      *(Superseded 2026-12-17: sample `src/gone/live.c`", 7)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [self.cited("src/gone/live.c", number)])
        result = self.other("- item\n\n    *(Superseded 2026-12-17: sample\n  continued\n"
                            "after `src/gone/live.c`")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_marker_inside_a_span_that_runs_over_a_lazy_line_is_not_a_note(self):
        for body, number in (("text `a *(Superseded 2026-12-17: n\n10. b` src/gone/live.c", 6),
                             ("- text `a *(Superseded 2026-12-17: n\n  2. b` src/gone/live.c", 6),
                             ("10. text `a *(Superseded 2026-12-17: n\n    2. b` src/gone/live.c", 6),
                             ("text `a *(Superseded 2026-12-17: n\n[r]: http://example.invalid\n"
                              "b` src/gone/live.c", 7),
                             ("text `a *(Superseded 2026-12-17: n\n    b` src/gone/live.c", 6)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [self.cited("src/gone/live.c", number)])

    def test_each_branch_of_the_paragraph_model(self):
        # Nested items have their own indentation; a lazy line outside them
        # begins a block. markdown-it settles which link of a body is live and
        # which lies inside code.
        for body, problems in (
                ("word \\`` mid *(Superseded 2026-12-17: x ` end\n`src/gone/dead.c` more",
                 [self.cited("src/gone/dead.c", 6)]),
                ("  * 10. *(Superseded 2026-12-17: x\n     1) `src/gone/dead.c`",
                 [self.cited("src/gone/dead.c", 6)]),
                ("- - a `x\n      - b [l](gone.md) `\n        2. [l2](gone2.md) `",
                 [f"{OTHER}:6: link to gone.md, which is not in the tree"]),
                ("- - a `x\n      - b [l](gone.md) `\n      2. [l2](gone2.md) `",
                 [f"{OTHER}:6: link to gone.md, which is not in the tree",
                  f"{OTHER}:7: link to gone2.md, which is not in the tree"]),
                ("-     text `a\n  x [l](gone.md) `\n      2. [l2](gone2.md) `",
                 [f"{OTHER}:6: link to gone.md, which is not in the tree"]),
                ("  - item\n    x [l](gone.md) `\n  2. [l2](gone2.md) `",
                 [f"{OTHER}:6: link to gone.md, which is not in the tree",
                  f"{OTHER}:7: link to gone2.md, which is not in the tree"]),
                ("-     text `a\n  x [l](gone.md) `\n2. [l2](gone2.md) `",
                 [f"{OTHER}:6: link to gone.md, which is not in the tree",
                  f"{OTHER}:7: link to gone2.md, which is not in the tree"])):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), problems)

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
                self.assertIn(f"{OTHER}: line {number}: holds raw HTML, a setext heading or "
                              "a carriage return", result.stderr)

    def test_an_equals_line_after_a_paragraph_is_refused_inside_a_container(self):
        # GitHub ends the paragraph at the underline, so the link on the next line
        # is live; reading the underline as text would keep the code span open and
        # hide it. The module does not track the container, so it refuses the line.
        for body, number in (("- a `\n  ===\n  [x](gone.md) b`", 6),
                             ("> a `\n> ===\n> [x](gone.md) b`", 6),
                             ("> a `\n>===\n>[x](gone.md) b`", 6),
                             ("- a `\n\t===\n\t[x](gone.md) b`", 6),
                             ("1. a `\n   ===\n   [x](gone.md) b`", 6),
                             ("- - a `\n    ===\n    [x](gone.md) b`", 6),
                             ("- a\n  b `\n  ===\n  [x](gone.md) c`", 7),
                             ("- a `\n  ===\n  [x](gone.md) b`\n  more [y](gone2.md)", 6),
                             ("Title\n    ===", 6)):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(f"{OTHER}: line {number}: holds raw HTML, a setext heading or "
                              "a carriage return", result.stderr)

    def test_a_lazy_equals_line_at_column_zero_is_read_as_text(self):
        # At column zero with no marker the line continues the paragraph lazily,
        # as GitHub reads it: the span stays open and the link inside it is hidden.
        for body in ("- a `\n===\n[x](gone.md) b`", "> a `\n===\n> [x](gone.md) b`"):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_list_item_four_columns_past_its_list_is_text_on_a_lazy_line(self):
        # A list item on a lazy line, indented four columns or more past the item that holds
        # the paragraph's list, continues the paragraph in GitHub: it is text, with its code
        # spans, and not a line of code of its own. A link on it is live; one inside a code
        # span on it is not reported.
        result = self.other("10.   word\n    - `a [l](gone.md) b` c")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.setUp()
        result = self.other("10.   word\n    - [x](gone.md)")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:6: link to gone.md, which is not in the tree"])

    def test_code_spans_pair_through_githubs_scan_cache(self):
        # A backtick string that finds no closer marks its paragraph scanned, and
        # a later string is literal when the scan's cache last saw its length at or
        # before it. A span's own scan refreshes the cache with the shorter strings
        # it passes, so after an unmatched string two backticks that a plain
        # same-length pairing would join are literal in GitHub, and the link between
        # them is live. Each line of each body is one paragraph line in markdown-it.
        for body in ("x ``` y\n``a ` M`` b\ntext `a\n2. [x](gone.md) `",
                     "x `` y\n``a ` M`` b\ntext `a\n2. [x](gone.md) `",
                     "x ` y\n``a M`` b\ntext `a\n2. [x](gone.md) `",
                     "`\ntext `a\n2. [x](gone.md) `",
                     "code M\n       ```\n``a ` M`` b\ntext `a\n2. [x](gone.md) `"):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(self.problems(result), [f"{OTHER}:{4 + len(body.splitlines())}: link to "
                                                       "gone.md, which is not in the tree"])
        # Where every string is matched, or the cache still sees the closer, the
        # span holds and the link inside it is not read.
        for body in ("text `a\n2. [x](gone.md) `", "x ` y\n``a ` M`` b\ntext `a\n2. [x](gone.md) `",
                     "x `` y\n``a M`` b\ntext `a\n2. [x](gone.md) `",
                     "x ``` y\n``a M`` b\ntext `a\n2. [x](gone.md) `",
                     "x ``` y\n`a M` b\ntext `a\n2. [x](gone.md) `"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0, body)

    def test_a_bracket_before_a_code_span_and_a_stray_backtick_is_refused(self):
        # GitHub reads a bracket's link text ahead of the text after it, and a backtick
        # string with no closer in that look-ahead marks the paragraph scanned from the
        # bracket on. GitHub then leaves unformed the code span this check opens between
        # the two, and shows what the check blanks: a live link went unreported (the third
        # review of #449; the check before #434 read it right). The bracket's line is
        # refused: over lines and on one line, with an image, and for a path in a link's text.
        for body in ("[`\n[b](gone.md) `c`", "[` [b](gone.md) `c`", "![ `\n[b](gone.md)\n`c`",
                     "[see `src/gone/x.c` and `](y)"):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, 5, 'holds a "[", then a code span, then a backtick string '
                                      'that pairs with none')
        # A refusal of the line's own says more, and comes first.
        self.refused("[a](go`ne.md) `x`", 5, "holds a backtick inside the target or title of a link "
                                              "or image")
        # Nothing is refused where every string is matched, where the bracket is escaped or
        # inside a code span, or where no code span stands between the bracket and the stray.
        for body in ("[a](gone.md) `x`", "[`c`](gone.md)", "a `[` b `c` d `", "[ `` `c`"):
            with self.subTest(body=body):
                self.setUp()
                result = self.other(body)
                self.assertIn(result.returncode, (0, 1), result.stderr)
        result = self.other("\\[`c` [b](gone.md) d `")
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:5: link to gone.md, which is not in the tree"])
        # A superseded section reads none of its lines and refuses none; what it holds must
        # not hide the look-ahead of a paragraph in current text (the fourth review of #449).
        self.refused("## Superseded\n\n[s `b` c `d\n\n## Current\n\n[a `b\n[x](gone.md) c` d `e", 11,
                     'holds a "[", then a code span, then a backtick string that pairs with none')
        result = self.other("## Superseded\n\n[s `b` c `d\n\n## Current\n\n[l](gone.md)")
        self.assertEqual(self.problems(result),
                         [f"{OTHER}:11: link to gone.md, which is not in the tree"])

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
        for text in ("    [plan]: gone.md", "[plan]: gone.md trailing words",
                     "`handlers[kind](gone)`", "[a](HTTPS://example.invalid/gone.md)",
                     "[a](#gone)"):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(self.other(text).returncode, 0, text)

    def test_a_definition_label_that_is_not_plain_text_is_refused(self):
        # markdown-it-py reads a definition's label with its inline rules: a backslash escapes,
        # brackets nest and a backtick string opens a code span. A label with any of them in it
        # may be a definition for this check and paragraph text for markdown-it-py, and a
        # paragraph that ends at the line for one runs on for the other: the code spans of its
        # lines then pair otherwise, and a live link was left unreported (the fifth review of
        # #449; the check before #434 read it right). The line is refused. So is a footnote
        # definition, with which GitHub ends a paragraph wherever the line stands.
        for body in ("[a`[b]: case.md\n`x [y](gone.md) `",
                     "[x`y<b>[r]: case.md\n`M``(t)'![i](gone4.md)![\nword[x](gone.md)\\]``a``word",
                     "[a\\]b]: gone.md", "[a[b]c]: x", "[![i](x.png)]: t", "- [a[b]: x", "> [a\\]b]: x"):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, 5, "a link reference definition whose label holds a bracket, "
                                      "a backslash or a backtick")
        for body in ("[^1]: see [x](gone.md)\n`y `", "[^1]: x`\n[y](gone.md) `", "[^1]:\n`x\n[y](gone.md) `"):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, 5, "a footnote definition")
        # A footnote definition ends a paragraph in GitHub wherever the line stands (checked
        # with GitHub's own renderer): after a paragraph line, on a lazy line of a list item,
        # under a quote marker. markdown-it-py reads the line as text there, and so did this
        # check, pairing the backtick strings of the lines around it: a link of the note went
        # unreported (the focused review of this pull request's rebase). So the line is
        # refused wherever it stands.
        for body, number in (("word[^1] `x\n[^1]: see [z](gone.md) y`", 6),
                             ("word `x\n[^1]: see [z](gone.md) y`", 6),
                             ("- word\n[^1]: see [z](gone.md)", 6),
                             ("> word\n> [^1]: see [z](gone.md)", 6),
                             ("word\n[^1]: gone.md", 6)):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, number, "a footnote definition")
        # A plain label is a definition in both, and its target is read.
        result = self.other("[r]: gone.md\n\nSee [it][r].")
        self.assertEqual(self.problems(result), [f"{OTHER}:5: link to gone.md, which is not in the tree"])
        # A label of that shape in a heading or a table cell is text, which GitHub shows as it
        # stands: nothing is refused, and no word of it is a link target.
        for body in ("# [^1]: gone.md", "| h | k |\n|---|---|\n| [^1]: gone.md | y |"):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.other(body).returncode, 0)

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
