"""Exercise the spec path check on a small repository built for each case.

The fixture's main spec, SPECS_TEXT, holds every shape the check must read or
leave out; a case changes one line of it and asserts the outcome. A path under
src/gone/ is never in the tree, so citing it in live text must fail.
"""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_spec_paths  # noqa: E402


CASES = Path(__file__).with_name("spec_path_cases.json")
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
Spaced: [the tool]( ../../scripts/tool.py ), titled: [the tool](../../scripts/tool.py "it").
A directory: [the directory](../../src/backend/access/lakehouse).
A query and an escape: [q](../../scripts/tool.py?raw=1), [e](../../scripts/t%6Fol.py).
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
*(Superseded 2026-12-17: closed at the end, names `src/gone/closed.c`)*

After a blank line `{HERE}` is read again.
### A live heading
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
`{HERE}`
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
                         "spec paths: 37 citations resolve (8 exceptions in use)")

    def test_records_and_proposals_are_not_read(self):
        # RECORDS name four paths that are not in the tree, and none is reported.
        for path in ("retro.c", "handoff.c", "session.c", "upstream.c"):
            self.assertNotIn(path, self.check().stderr)

    def test_superseded_text_may_name_former_paths(self):
        for path in ("in-a-section.c", "in-a-subsection.c", "in-a-superseded-fence.c",
                     "in-a-numbered-section.c", "in-a-note.c", "second.c",
                     "in-a-note-mid-line.c", "closed.c"):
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
        line = "*(Superseded 2026-12-17: closed at the end, names `src/gone/closed.c`)*"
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

    def test_text_after_a_blank_line_is_read(self):
        self.fails_on(f"After a blank line `{HERE}` is read again.", "src/gone/after-a-blank.c")

    def test_text_after_a_heading_is_read(self):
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

    def refused(self, body, number, reason):
        """Make OTHER hold `body` from line 5 and require the check to refuse it."""
        result = self.other(body)
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn(f"{OTHER}: line {number}: {reason}", result.stderr)

    def test_a_note_that_does_not_close_in_its_text_is_refused(self):
        for end in ("", "\n\nLater )*", "\n```\n)*\n```", "\n## Next )*", "\n<!-- c )* -->",
                    "\n```\nx\n```\nlater )*", "\n## Next\nlater )*",
                    "\n> later )*", "\n- later )*", "\n  2. later )*", "\n2.\nlater )*",
                    "\n***\nlater )*", "\n    # x )*", "\n    ```\nlater )*", "\n    ~~~\nlater )*",
                    "\n    <!-- c -->\nlater )*", "\n[^1]: later.md )*",
                    "\n---|:--\nlater )*"):
            with self.subTest(end=end):
                self.setUp()
                self.refused("*(Superseded 2026-12-17: open, `src/gone/x.c`" + end, 5,
                             "a superseded note does not close")

    def test_a_note_in_a_quote_ends_at_its_blank_line(self):
        self.refused("> *(Superseded 2026-12-17: old\n>\n> [gone](gone.md)\n>\n> end)*", 5,
                     "a superseded note does not close")

    def test_a_note_that_may_open_in_indented_code_is_refused(self):
        for start in ("    ", "\t", "  \t", "-     ", ">\t", "    See "):
            with self.subTest(start=start):
                self.setUp()
                self.refused(f"{start}*(Superseded 2026-12-17: x\n[a](gone.md))*", 5,
                             "a superseded note opens after four columns of indentation")

    def test_a_note_runs_over_lines_that_continue_its_paragraph(self):
        for line in ("old", "é", "2 a", "2.5 a", "`a`", "**a** b", "*a* b", "[a](old.md)", "(a)",
                     "\"a\"", "/a", ".a", "— a", "“a”", "§5", "→ a", "        a"):
            with self.subTest(line=line):
                self.setUp()
                result = self.other(f"*(Superseded 2026-12-17: a\n{line} src/gone/a.c\n)* src/gone/b.c")
                self.assertEqual(self.problems(result), [self.cited("src/gone/b.c", 7)])

    def test_what_may_end_a_superseded_section_is_refused(self):
        for body, number in (("- item\n\n    ## Live", 9), ("- item\n\n\t## Live", 9), ("1.  a\n    - # Live", 8),
                             ("The count was\n14. It rose.\n---", 9),
                             ("The count was\n14. It rose.\n===", 9), ("- a\n  ===", 8), ("- a\n-", 8), ("x <h2>Live</h2>", 7),
                             ("- a\n\n    <H1 id=x>Live</H1>", 9)):
            with self.subTest(body=body):
                self.setUp()
                self.refused(f"## Superseded\n\n{body}\n\n[gone](gone.md)", number, "")
        self.assertEqual(self.other("## Superseded\n\nold\n\n---\n\n[gone](gone.md)").returncode, 0)

    def test_a_higher_heading_ends_a_superseded_section(self):
        result = self.other("## Old\n\n### Superseded\n\n[a](old.md)\n\n## Live\n\n[a](gone.md)")
        self.assertEqual(self.problems(result), [f"{OTHER}:13: link to gone.md, which is not in the tree"])

    def test_unusual_whitespace_is_refused(self):
        for char in "\ufeff\x0c\x0b\x00\x1f\x7f\x85\xa0\u2028":
            with self.subTest(char=char):
                self.setUp()
                self.refused(f"See{char}x.", 5, "holds whitespace other than a space or a tab")
        self.change({OTHER: "\ufeff```\nx\n```\n\n[gone](gone.md)\n"})
        self.assertEqual(self.check().returncode, 2)

    def test_a_note_opens_in_text_only(self):
        for body in ("## Was *(Superseded 2026-12-17: `src/gone/x.c`)*",
                     "```\n*(Superseded 2026-12-17: src/gone/x.c)*\n```",
                     "\\*(Superseded 2026-12-17: `src/gone/x.c`)*"):
            with self.subTest(body=body):
                self.setUp()
                self.assertIn("src/gone/x.c", self.other(body).stderr)

    def test_two_notes_on_a_line_and_the_text_between(self):
        result = self.other("*(Superseded 2026-12-17: src/gone/a.c)* src/gone/b.c "
                            "*(Superseded 2026-12-17: src/gone/c.c\nsrc/gone/d.c)* src/gone/e.c")
        self.assertEqual(self.problems(result),
                         [self.cited("src/gone/b.c"), self.cited("src/gone/e.c", 6)])

    def test_a_definition_in_superseded_text_is_checked(self):
        # It defines its label for the whole document. A link there is exempt.
        for body, number in (("## Superseded\n\n[x](old.md)\n\n[r]: gone.md", 9),
                             ('[r *(Superseded 2026-12-17: x]: gone.md ")*"', 5)):
            with self.subTest(body=body):
                self.setUp()
                self.assertEqual(self.problems(self.other(body)),
                                 [f"{OTHER}:{number}: link to gone.md, which is not in the tree"])

    def test_a_comment_is_read(self):
        self.fails_on(f"After the comment `{HERE}` is read.", "src/gone/after-a-comment.c")
        self.assertIn(self.cited("src/gone/x.c"), self.other("<!-- src/gone/x.c -->").stderr)
        self.assertIn("link to gone.md", self.other("<!-- [a](gone.md) -->").stderr)

    def test_raw_html_and_carriage_returns_are_refused(self):
        self.refused("<div>", 5, "")
        self.refused("a\rb", 5, "")

    def test_an_html_link_is_refused(self):
        for body in ('See <a href="gone.md">x</a>.', "An <img alt='x' SRC=gone.png>.",
                     "An <img srcset = 'gone.png'>.", 'See <a href\n="gone.md">x</a>.'):
            with self.subTest(body=body):
                self.setUp()
                self.refused(body, 5, "an HTML href or src")
        self.assertEqual(self.other('```\n<a href="gone.md">\n```').returncode, 0)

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
        for link in ('[a](gone.md "t")', "[a]( gone.md )", "[a](gone.md?x=1)", "[a](g%6Fne.md)",
                     "![a](gone.md)", "[plan]: gone.md", '   [plan]: gone.md "why"',
                     "- [a\nb]: gone.md", "`f[a](gone.md)`", "    [a](gone.md)"):
            with self.subTest(link=link):
                self.setUp()
                self.assertEqual(self.problems(self.other(link)),
                                 [f"{OTHER}:{5 + link.count(chr(10))}: link to gone.md, "
                                  "which is not in the tree"])

    def test_a_target_that_is_not_plain_is_refused(self):
        for text, opener in (("[a](<gone.md>)", "]("), ("[a](gone.md 't')", "]("), ("[a](gone.md", "]("),
                             ("[a](\ngone.md)", "]("), ("[a](see the text)", "]("), ("[a](go(ne).md)", "]("),
                             ("[a](gone\\_.md)", "]("), ("[a]()", "]("), ("[plan]:\ngone.md", "]:"),
                             ("[plan]: gone.md\\", "]:"), ("[plan]: <gone.md>", "]:"),
                             ("[plan]: gone.md 't'", "]:"), ("[^1]: a note", "]:")):
            with self.subTest(text=text):
                self.setUp()
                self.refused(text, 5, f'no plain target after "{opener}"')

    def test_another_site_and_this_page_are_not_checked(self):
        for text in ("[a](HTTPS://example.invalid/gone.md)", "[a](#gone)", "[a]: mailto:a@example.invalid"):
            with self.subTest(text=text):
                self.setUp()
                self.assertEqual(self.other(text).returncode, 0, text)
        for target in ("gone.md:12", "https:gone.md"):
            self.assertEqual(self.other(f"[a]({target})").returncode, 1)

    def test_no_live_link_passes_unreported(self):
        # Each case holds the relative targets GitHub's Markdown library shows as links: every
        # one is a citation of the check, or the check refuses the document.
        cases = json.loads(CASES.read_text())
        self.assertGreater(len(cases), 100)
        read = 0
        for case in cases:
            with self.subTest(text=case["text"]):
                try:
                    found = {path for _, kind, path in check_spec_paths.citations(case["text"])
                             if kind == "link"}
                except check_spec_paths.CannotRun:
                    continue
                read += 1
                self.assertLessEqual(set(case["live"]), found)
        self.assertGreater(read, 50)

    def test_a_link_in_a_fence_is_code(self):
        self.assertEqual(self.other("```\n[a](gone.md)\nfor x in y[1]:\n```").returncode, 0)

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
