"""Exercise the core-allowlist check on small repositories built for each case.

Each repository has an upstream commit and, like a squash import, a fork
commit with no parent: the base is in the object store but not in the fork's
history. RULES.md is read from the working tree, so a case edits it in place.
No case reaches the network: the one that fetches a base uses a local mirror.
"""

import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest


CHECK = Path(__file__).with_name("check_core_allowlist.py")
RULES = "specs/lakehouse/RULES.md"
IDENTITY = ("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid")

BASE = {  # the upstream tree
    "src/backend/commands/tablecmds.c": "upstream commands\n",
    "src/backend/parser/gram.y": "upstream grammar\n",
    "src/backend/access/lakehouse/fdw.c": "lakehouse\n",
    "src/test/modules/meson.build": "subdir('dummy_index_am')\n",
    "Makefile": "all:\n",
}
FORK = {  # the fork's changes: content by path
    "src/backend/commands/tablecmds.c": "fork commands\n",
    "src/backend/parser/gram.y": "fork grammar\n",
    "src/backend/access/lakehouse/fdw.c": "fork lakehouse\n",
    "src/test/modules/dummy_table_am/dummy_table_am.c": "test access method\n",
    "Makefile": "all:\nlakehouse-check:\n",
}
OWN = {  # this repository's files, which need no entry
    "scripts/tool.py": "print()\n",
    "specs/lakehouse/README.md": "specs\n",
    ".github/workflows/ci.yml": "on: push\n",
    "AGENTS.md": "rules\n",
}
GRAMMAR = "| grammar | `src/backend/parser/gram.y` | time travel |"
COMMANDS = "| commands | `src/backend/commands/tablecmds.c` | options |"
BUILD = "| build | `Makefile` | make targets |"
TESTS = "| tests | `src/test/modules/dummy_table_am/` | the fork's test access method |"
ROWS = "\n".join([GRAMMAR, COMMANDS, BUILD, TESTS])
EXEMPT = ("This section does not govern the lakehouse directories "
          "(`src/backend/access/lakehouse/`) or this repository's own files "
          "(`specs/`, `scripts/`, `.github/`, `.githooks/`, `.gitignore`, "
          "`AGENTS.md`, `CLAUDE.md`, `GEMINI.md`), which are not PostgreSQL "
          "source.")


def rules(rows=ROWS, after=""):
    return f"""# RULES

## 2. Upstream sync cadence

Text.

## 3. Core-allowlist (files outside the lakehouse directories)

| Area | Files | What the change does |
|---|---|---|
{rows}

{EXEMPT}

{after}
## 4. Code style

Text.
"""


def line_of(text, needle):
    """The 1-based number of the one line equal to `needle`."""
    return text.split("\n").index(needle) + 1


class CoreAllowlistTest(unittest.TestCase):
    def setUp(self):
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        self.home = Path(tempdir.name)
        self.repo = self.home / "fork"
        self.repo.mkdir()
        self.git("init", "-q", "-b", "main")
        # Rename detection on by default, as a user's config or a future Git may
        # have it: the check must still see a renamed file's old path.
        self.git("config", "diff.renames", "true")
        self.write(BASE)
        self.commit("upstream")
        self.base = self.output("rev-parse", "HEAD")
        self.git("checkout", "-q", "--orphan", "fork")
        self.write({**FORK, **OWN, ".github/postgres-base": self.base + "\n", RULES: rules()})
        self.commit("fork")

    # Building the fixture.

    def git(self, *args, where=None):
        result = subprocess.run(["git", "-C", str(where or self.repo), *IDENTITY, *args],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def output(self, *args, where=None):
        return subprocess.run(["git", "-C", str(where or self.repo), *args],
                              check=True, capture_output=True, text=True).stdout.strip()

    def write(self, tree, where=None):
        for path, content in tree.items():
            target = Path(where or self.repo) / path
            if content is None:
                target.unlink()
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content)

    def commit(self, message="fork", where=None):
        self.git("add", "-A", where=where)
        self.git("commit", "-q", "-m", message, where=where)

    def change(self, tree):
        """Change, add or delete files and commit, as a later fork change would."""
        self.write(tree)
        self.commit("later change")

    def check(self, *options, text=None):
        """Run the check on the fixture without the network; `text` replaces RULES §3's file."""
        if text is not None:
            (self.repo / RULES).write_text(text)
        return self.check_on(self.repo, "--no-fetch", *options)

    def check_on(self, repo, *options):
        result = subprocess.run(
            [sys.executable, "-B", str(CHECK), "--root", str(repo), *options],
            capture_output=True, text=True)
        self.assertIn(result.returncode, (0, 1, 2), result.stderr)
        return result

    def disagreement(self, without_entry, without_change, head="HEAD"):
        """The stderr a mismatch prints: a summary line, then one line per finding."""
        lines = ["core allowlist: RULES §3 and the tree disagree (base %s, head %s): "
                 "%d changed file(s) have no table entry, "
                 "%d table entry/entries match no changed file"
                 % (self.base[:12], self.output("rev-parse", head)[:12],
                    len(without_entry), len(without_change))]
        lines += ["  no table entry: " + path for path in without_entry]
        lines += ["  no changed file: " + entry for entry in without_change]
        return "\n".join(lines) + "\n"

    def entry(self, row, text=None):
        """How a mismatch names a table row: path, area and line."""
        area, files = [cell.strip() for cell in row.strip("|").split("|")[:2]]
        return "%s (%s, specs/lakehouse/RULES.md:%d)" % (
            files.strip("`"), area, line_of(text or rules(), row))

    # Agreement.

    def test_agreement(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(),
                         "core allowlist: 4 changed PostgreSQL files match 4 table entries "
                         "(base %s, head %s)"
                         % (self.base[:12], self.output("rev-parse", "HEAD")[:12]))

    def test_lakehouse_and_repository_files_need_no_entry(self):
        self.change({"src/backend/access/lakehouse/new.c": "x\n", "scripts/other.py": "",
                     ".githooks/pre-commit": "", "CLAUDE.md": "x", "specs/lakehouse/x.md": "",
                     ".github/postgres-base": self.base + "\n"})
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_file_beside_an_exempt_directory_is_not_exempt(self):
        self.change({"src/backend/access/lakehouse_extra.c": "x\n", "scripts.txt": "x\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(
            ["scripts.txt", "src/backend/access/lakehouse_extra.c"], []))

    def test_directory_entry_covers_new_files_while_any_remain(self):
        self.change({"src/test/modules/dummy_table_am/second.c": "x\n"})
        self.assertEqual(self.check().returncode, 0)
        self.change({"src/test/modules/dummy_table_am/dummy_table_am.c": None,
                     "src/test/modules/dummy_table_am/second.c": None})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement([], [self.entry(TESTS)]))

    def test_file_entry_is_exact_and_does_not_cover_a_neighbour(self):
        self.change({"src/backend/parser/gram.y.bak": "x\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(["src/backend/parser/gram.y.bak"], []))

    def test_deleting_an_upstream_file_counts_as_a_change(self):
        self.change({"src/backend/parser/gram.y": None})
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    # Mismatches.

    def test_changed_file_without_an_entry_fails(self):
        self.change({"src/backend/catalog/index.c": "fork\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(["src/backend/catalog/index.c"], []))

    def test_entry_matching_no_changed_file_fails(self):
        self.change({"src/backend/parser/gram.y": BASE["src/backend/parser/gram.y"]})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement([], [self.entry(GRAMMAR)]))

    def test_both_directions_are_reported_in_one_run(self):
        self.change({"src/backend/catalog/index.c": "fork\n",
                     "src/backend/parser/gram.y": BASE["src/backend/parser/gram.y"]})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(
            ["src/backend/catalog/index.c"], [self.entry(GRAMMAR)]))

    def test_a_renamed_file_needs_both_of_its_paths(self):
        # Rename detection is on in the fixture's config and the check turns it
        # off: the upstream path a rename removes is still a change.
        self.git("mv", "src/test/modules/meson.build", "src/test/modules/meson2.build")
        self.commit("rename")
        result = self.check()
        self.assertEqual(result.stderr, self.disagreement(
            ["src/test/modules/meson.build", "src/test/modules/meson2.build"], []))

    def test_head_selects_the_tree(self):
        # The upstream commit changes nothing, so every entry matches nothing.
        result = self.check("--head", "main")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(
            [], [self.entry(row) for row in (GRAMMAR, COMMANDS, BUILD, TESTS)], head="main"))

    # RULES §3 that cannot be read.

    def test_a_bare_name_is_a_root_file_not_a_basename(self):
        row = GRAMMAR.replace("`src/backend/parser/gram.y`", "`gram.y`")
        result = self.check(text=rules(ROWS.replace(GRAMMAR, row)))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(
            ["src/backend/parser/gram.y"], ["gram.y (grammar, specs/lakehouse/RULES.md:%d)"
                                            % line_of(rules(row), row)]))

    def test_a_row_in_any_but_the_plain_form_is_refused(self):
        # Each shape is one GitHub renders differently from a plain row, or could;
        # the check refuses them all rather than model how each renders.
        path = "`src/backend/catalog/index.c`"
        for row in ("| grammar | `src/backend/parser/gram.y` \\| `src/include/parser/kwlist.h` | t |",
                    "| grammar | `src/backend/parser/gram.y|kwlist.h` | t |",
                    "| grammar | `src/backend/parser/gram.y` | t | an extra cell |",
                    "| grammar | `src/backend/parser/gram.y` |",
                    "| src/backend/parser/gram.y |",
                    "| commands | | options |",
                    "| grammar | `src/backend/parser/gram.y` `src/include/parser/kwlist.h` | t |",
                    "| b \\| %s | w |" % path,
                    "| b | <!-- %s --> | w |" % path,
                    "| <b>x</b> | %s | w |" % path,
                    "| b | %s | a <b>bold</b> note |" % path,
                    "| `b` | %s | w |" % path,
                    "   | b | %s | w |" % path,
                    "    | b | %s | w |" % path,
                    "\t| b | %s | w |" % path,
                    "b | %s | w" % path,
                    "- b | %s | w" % path,
                    "1. b | %s | w" % path,
                    "> b | %s | w |" % path,
                    "<div> | %s | w" % path,
                    "| gram\\mar | %s | w |" % path,
                    "| gram\tmar | %s | w |" % path,
                    "| b | %s | a\\b |" % path,
                    "| b | %s | a<b> |" % path,
                    "| b | %s | a\tb |" % path):
            with self.subTest(row=row):
                text = rules(ROWS + "\n" + row)
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                if row.startswith(("<div>", "| b | <!--")):
                    self.assertIn("holds raw HTML, a setext heading or a carriage return", result.stderr)
                else:
                    self.assertIn("specs/lakehouse/RULES.md:%d: a table row must have the form"
                                  % line_of(text, row), result.stderr)

    def test_the_header_and_delimiter_are_exact(self):
        head = "| Area | Files | What the change does |"
        for old, new, message in (
                (head, "| Area | Paths | What the change does |", "must begin with the header"),
                (head, "Area | Files | What the change does", "must begin with the header"),
                (head, "  " + head, "must begin with the header"),
                (head, "| Area | Files | Why |", "must begin with the header"),
                ("|---|---|---|", "|:---|---|---|", "followed by its delimiter row"),
                ("|---|---|---|", "    |---|---|---|", "followed by its delimiter row"),
                ("|---|---|---|", "| --- | --- | --- |", "followed by its delimiter row")):
            with self.subTest(new=new):
                result = self.check(text=rules().replace(old, new, 1))
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(message, result.stderr)

    def test_a_pipe_line_before_the_header_is_refused(self):
        head = "| Area | Files | What the change does |"
        text = rules().replace(head, COMMANDS + "\n\n" + head)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md:%d: the table must begin with the header"
                      % line_of(text, COMMANDS), result.stderr)

    def test_a_no_break_space_line_is_not_blank(self):
        head = "| Area | Files | What the change does |"
        for text, message in (
                (rules(ROWS + "\n\u00a0"), "a table row must have the form"),
                (rules().replace("\n" + head, "\u00a0\n" + head), "must follow a blank line")):
            with self.subTest(message=message):
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(message, result.stderr)

    def test_the_table_must_follow_a_blank_line(self):
        # A table straight after a list or quote line is not a table on GitHub.
        head = "| Area | Files | What the change does |"
        for before in ("- an item", "> a quote", "prose"):
            with self.subTest(before=before):
                result = self.check(text=rules().replace("\n" + head, "\n" + before + "\n" + head))
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("the table must follow a blank line", result.stderr)

    def test_code_or_a_comment_ends_the_table(self):
        # GitHub ends a table at a fence or an HTML block; a row after it is prose.
        for block in ("<!-- a note -->", "```\nz\n```"):
            with self.subTest(block=block):
                text = rules(ROWS + "\n" + block + "\n" + COMMANDS.replace("commands", "more")
                             .replace("tablecmds.c", "indexcmds.c"))
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("a line with a pipe outside the table", result.stderr)

    def test_prose_between_the_header_and_its_delimiter_is_refused(self):
        head = "| Area | Files | What the change does |"
        result = self.check(text=rules().replace(head + "\n", head + "\nprose\n", 1))
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("the header must be followed by its delimiter row", result.stderr)

    def test_the_governing_sentence_must_list_paths(self):
        for old in ("(`src/backend/access/lakehouse/`)", "(`specs/`, `scripts/`, `.github/`, "
                    "`.githooks/`, `.gitignore`, `AGENTS.md`, `CLAUDE.md`, `GEMINI.md`)"):
            with self.subTest(old=old[:20]):
                result = self.check(text=rules().replace(old, "(the files named elsewhere)"))
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("lists no path", result.stderr)

    def test_prose_with_a_pipe_before_the_header_is_refused(self):
        head = "| Area | Files | What the change does |"
        text = rules().replace(head, "prose | with a pipe\n\n" + head)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("specs/lakehouse/RULES.md:%d: the table must begin with the header"
                      % line_of(text, "prose | with a pipe"), result.stderr)

    def test_a_heading_that_only_contains_the_section_title_is_not_the_section(self):
        # It must begin with the title; one that merely holds it is another section.
        decoy = "## See ## 3. Core-allowlist for the table"
        text = rules().replace("## 3. Core-allowlist", decoy + "\n\nNo pipes here.\n\n## 3. Core-allowlist")
        self.assertIn(decoy, text)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.count("match 4 table entries"), 1, result.stdout)

    def test_a_second_header_is_rejected(self):
        head = "| Area | Files | What the change does |"
        result = self.check(text=rules(ROWS + "\n" + head))
        self.assertEqual(result.returncode, 2)
        self.assertIn("a second header", result.stderr)

    def test_a_token_that_is_not_a_path_is_rejected(self):
        row = GRAMMAR.replace("`src/backend/parser/gram.y`",
                              "`src/backend/parser/gram.y`, `if a new node is needed`")
        text = rules(ROWS.replace(GRAMMAR, row))
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md:%d: 'if a new node is needed' is not a path or a "
                      "directory" % line_of(text, row), result.stderr)

    def test_raw_html_setext_and_carriage_returns_are_refused_anywhere_in_rules(self):
        for extra in ("<div>\n\n## Superseded\n\n</div>", "Old title\n=========",
                      "<!-- a --> text", "a\r"):
            with self.subTest(extra=extra):
                result = self.check(text=rules(ROWS, extra + "\n"))
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("holds raw HTML, a setext heading or a carriage return", result.stderr)

    def test_a_carriage_return_is_refused_in_a_row_or_as_a_line_ending(self):
        for text in (rules(ROWS + "\n| x\r | `src/backend/catalog/index.c` | w |"),
                     rules().replace("\n", "\r\n"),
                     rules().replace("| Area |", "text\r```\n\n| Area |", 1)):
            with self.subTest(text=text[:40]):
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("holds raw HTML, a setext heading or a carriage return", result.stderr)

    def test_a_block_between_the_header_and_its_delimiter_is_refused(self):
        head = "| Area | Files | What the change does |"
        for block in ("<!-- note -->", "### Note", "```\nx\n```"):
            with self.subTest(block=block):
                result = self.check(text=rules().replace(head + "\n", head + "\n" + block + "\n", 1))
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("the header must be followed by its delimiter row", result.stderr)

    def test_wildcard_entry_is_rejected(self):
        row = "| nodes | `src/backend/nodes/*` | output support |"
        text = rules(ROWS + "\n" + row)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md:%d: 'src/backend/nodes/*' is not a path or a "
                      "directory" % line_of(text, row), result.stderr)

    def test_duplicate_entry_is_rejected(self):
        row = "| grammar again | `src/backend/parser/gram.y` | once more |"
        text = rules(ROWS + "\n" + row)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md:%d: src/backend/parser/gram.y is listed twice"
                      % line_of(text, row), result.stderr)

    def test_entry_in_an_exempt_directory_is_rejected(self):
        for token in ("src/backend/access/lakehouse/fdw.c", "scripts/tool.py", "CLAUDE.md"):
            with self.subTest(token=token):
                row = "| wrong | `%s` | should not be listed |" % token
                text = rules(ROWS + "\n" + row)
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2)
                self.assertIn("specs/lakehouse/RULES.md:%d: %s lies in a directory §3 does not "
                              "govern" % (line_of(text, row), token), result.stderr)

    def test_a_table_inside_a_code_block_is_not_read(self):
        block = "```\n| illustration | `not a path` | an example |\n```\n"
        result = self.check(text=rules(ROWS + "\n" + block))
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_fences_of_each_kind_hide_their_rows_and_close(self):
        # A stale-looking row inside each block is not read, and the real
        # table after the blocks still is, so each fence also closes.
        stale = "| illustration | `src/not/a/path.c` | an example |"
        for block in ("```text | with a pipe in its info string\n%s\n```" % stale,
                      "~~~\n```\n%s\n~~~" % stale):
            with self.subTest(block=block):
                head = "| Area | Files | What the change does |"
                text = rules().replace(head, block + "\n\n" + head)
                result = self.check(text=text)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.count("match 4 table entries"), 1, result.stdout)

    def test_a_block_that_starts_indented_or_after_a_marker_is_refused(self):
        # It may lie in a list item or a block quote, where GitHub can end it
        # where the check does not look.
        for block in ("   ```\n%s\n   ```", "- ```\n%s\n  ```", "> # a note\n\n%s", "  ## a note\n\n%s",
                      "- <!-- a note -->\n\n%s"):
            with self.subTest(block=block):
                stale = "| illustration | `src/not/a/path.c` | an example |"
                head = "| Area | Files | What the change does |"
                text = rules().replace(head, (block % stale) + "\n\n" + head)
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("starts a heading, code fence, HTML block, comment or block quote "
                              "indented or after a list or block-quote marker", result.stderr)

    def test_a_fence_closes_only_on_a_long_enough_bare_run_of_its_character(self):
        # Each block holds a row for a changed file the table does not list. On
        # GitHub the row is code, so the file has no entry and the check fails.
        stale = "| hidden | `src/backend/catalog/index.c` | in a code block |"
        self.change({"src/backend/catalog/index.c": "fork\n"})
        for block in ("````\n```\n%s\n````" % stale,
                      "```\n```text\n%s\n```" % stale,
                      "~~~~\n~~~\n%s\n~~~~" % stale):
            with self.subTest(block=block):
                head = "| Area | Files | What the change does |"
                result = self.check(text=rules().replace(head, block + "\n\n" + head))
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertEqual(result.stderr,
                                 self.disagreement(["src/backend/catalog/index.c"], []))

    def test_a_row_inside_an_html_comment_is_not_read(self):
        stale = "| hidden | `src/backend/catalog/index.c` | in a comment |"
        self.change({"src/backend/catalog/index.c": "fork\n"})
        result = self.check(text=rules(ROWS, "<!--\n" + stale + "\n-->\n"))
        self.assertEqual(result.stderr, self.disagreement(["src/backend/catalog/index.c"], []))

    def test_a_blank_line_ends_the_table(self):
        # On GitHub a pipe line after a blank line is a paragraph, not a row.
        row = "| more | `src/backend/catalog/index.c` | after a blank line |"
        text = rules(ROWS + "\n\n" + row)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md:%d: a line with a pipe outside the table"
                      % line_of(text, row), result.stderr)

    def test_the_header_needs_its_delimiter_row(self):
        text = rules().replace("|---|---|---|\n", "")
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("the header must be followed by its delimiter row", result.stderr)
        text = rules().replace("|---|---|---|\n", "|---|---|\n")
        self.assertIn("the header must be followed by its delimiter row",
                      self.check(text=text).stderr)

    def test_a_heading_of_a_lower_level_does_not_end_the_section(self):
        self.change({"src/backend/parser/gram.y": BASE["src/backend/parser/gram.y"]})
        head = "| Area | Files | What the change does |"
        text = rules().replace(head, "### 3.1 Notes\n\n" + head)
        result = self.check(text=text)
        self.assertEqual(result.stderr, self.disagreement([], [self.entry(GRAMMAR, text)]))

    def test_a_section_heading_inside_a_fence_does_not_start_the_section(self):
        # Before the real §3 come a fenced copy of its heading and a prose line
        # with a pipe; the prose belongs to §2, so it is not read as a row.
        text = rules().replace("## 3. Core-allowlist",
                               "```\n## 3. Core-allowlist (an example)\n```\n\n"
                               "A | B in prose.\n\n## 3. Core-allowlist", 1)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_the_governing_paragraph_must_be_prose(self):
        text = rules().replace(EXEMPT, "```\n" + EXEMPT + "\n```")
        result = self.check(text=text)
        self.assertEqual(result.returncode, 2)
        self.assertIn("must say which directories it does not govern", result.stderr)

    def test_a_header_at_the_end_of_the_section_or_before_code_is_refused(self):
        head = "| Area | Files | What the change does |"
        at_the_end = rules().split(head)[0] + "\n" + EXEMPT + "\n\n" + head + "\n## 4. Code\n"
        for text in (at_the_end,
                     rules().replace(head + "\n|---|---|---|", head + "\n```\n|---|---|---|\n```")):
            with self.subTest(text=text[-80:]):
                result = self.check(text=text)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("the header must be followed by its delimiter row", result.stderr)

    def test_a_fence_indented_as_code_does_not_open(self):
        # Four spaces make the line code, not a fence, so the table that follows
        # is read: a stale entry in it is reported.
        self.change({"src/backend/parser/gram.y": BASE["src/backend/parser/gram.y"]})
        head = "| Area | Files | What the change does |"
        text = rules().replace(head, "    ```\n\n" + head)
        result = self.check(text=text)
        self.assertEqual(result.stderr, self.disagreement([], [self.entry(GRAMMAR, text)]))

    def test_a_fence_that_opens_before_the_section_still_hides_its_rows(self):
        stale = "| illustration | `src/not/a/path.c` | an example |"
        text = rules().replace("## 3. Core-allowlist", "```\n## 3. Core-allowlist", 1)
        text = text.replace("| Area | Files |", stale + "\n```\n\n## 3. Core-allowlist (again)"
                            "\n\n| Area | Files |", 1)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_heading_inside_a_fence_does_not_end_the_section(self):
        self.change({"src/backend/parser/gram.y": BASE["src/backend/parser/gram.y"]})
        head = "| Area | Files | What the change does |"
        text = rules().replace(head, "```\n## 4. Not a heading\n```\n\n" + head)
        result = self.check(text=text)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("no changed file: src/backend/parser/gram.y", result.stderr)

    def test_a_missing_rules_file_is_reported(self):
        (self.repo / RULES).unlink()
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md cannot be read", result.stderr)

    def test_rules_that_are_not_utf8_are_reported(self):
        (self.repo / RULES).write_bytes(b"\xff\xfe\x00bad\n")
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertIn("specs/lakehouse/RULES.md is not UTF-8 text", result.stderr)


    def test_exemptions_must_be_stated(self):
        result = self.check(text=rules().replace(EXEMPT, "Section 3 governs every other file."))
        self.assertEqual(result.returncode, 2)
        self.assertIn("must say which directories it does not govern", result.stderr)

    def test_an_empty_table_is_rejected(self):
        result = self.check(text=rules(""))
        self.assertEqual(result.returncode, 2)
        self.assertIn("§3 lists no files", result.stderr)

    def test_entries_outside_section_three_are_ignored(self):
        retired = ("## Superseded\n\n| Area | Files | What the change does |\n|---|---|---|\n"
                   + GRAMMAR.replace("| grammar |", "| grammar, retired |") + "\n\n")
        result = self.check(text=rules(ROWS.replace(GRAMMAR + "\n", ""), retired))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, self.disagreement(["src/backend/parser/gram.y"], []))

    def test_missing_section_is_reported(self):
        result = self.check(text="# RULES\n\n## 4. Code style\n")
        self.assertEqual(result.returncode, 2)
        self.assertIn("has no '## 3. Core-allowlist' section", result.stderr)

    # The base commit.

    def test_invalid_base_is_rejected(self):
        for pin in ("abc", self.base + "0", self.base.upper(), " " + self.base,
                    self.base + " ", self.base + "\r", "\n" + self.base):
            with self.subTest(pin=pin):
                self.change({".github/postgres-base": pin + "\n"})
                result = self.check()
                self.assertEqual(result.returncode, 2)
                self.assertIn(".github/postgres-base is not one full commit ID and a newline",
                              result.stderr)
        self.change({".github/postgres-base": self.base})  # no newline is accepted
        self.assertEqual(self.check().returncode, 0)
        self.change({".github/postgres-base": self.base + "\n\n"})  # one newline, not two
        self.assertEqual(self.check().returncode, 2)
        self.change({".github/postgres-base": self.base + "\n"})

    def test_a_branch_without_a_base_file_is_reported(self):
        (self.repo / ".github/postgres-base").unlink()
        result = self.check()
        self.assertEqual(result.returncode, 2)
        self.assertIn(".github/postgres-base is missing", result.stderr)

    def fork_without_base(self, upstream=False):
        """A fork repository whose object store never held the base commit."""
        mirror = self.home / "upstream.git"
        if upstream:
            self.git("clone", "-q", "--bare", str(self.repo), str(mirror))
            self.git("config", "uploadpack.allowFilter", "true", where=mirror)
        fork = self.home / "imported"
        fork.mkdir()
        self.git("init", "-q", "-b", "main", where=fork)
        self.write({**BASE, **FORK, **OWN, ".github/postgres-base": self.base + "\n",
                    RULES: rules()}, where=fork)
        self.commit("squash import", where=fork)
        return (fork, "file://" + str(mirror)) if upstream else fork

    def test_missing_base_is_reported_without_the_fetch(self):
        result = self.check_on(self.fork_without_base(), "--no-fetch")
        self.assertEqual(result.returncode, 2)
        self.assertIn("base %s is not in the repository" % self.base[:12], result.stderr)

    def git_log(self, *options, where=None):
        """Run the check with a git wrapper that records each call; return (result, calls).

        A call is "<GIT_NO_LAZY_FETCH> <GIT_OPTIONAL_LOCKS> :: <arguments>".
        """
        log, wrapper = self.home / "git.log", self.home / "bin"
        wrapper.mkdir(exist_ok=True)
        (wrapper / "git").write_text(
            '#!/bin/sh\n'
            'printf \'%s %s :: %s\\n\' "$GIT_NO_LAZY_FETCH" "$GIT_OPTIONAL_LOCKS" "$*" '
            '>> "$GIT_LOG"\n'
            'exec ' + shutil.which("git") + ' "$@"\n')
        (wrapper / "git").chmod(0o755)
        env = dict(os.environ, PATH="%s:%s" % (wrapper, os.environ["PATH"]), GIT_LOG=str(log))
        result = subprocess.run(
            [sys.executable, "-B", str(CHECK), "--root", str(where or self.repo), *options],
            capture_output=True, text=True, env=env)
        self.assertIn(result.returncode, (0, 1, 2), result.stderr)
        return result, log.read_text().splitlines()

    def test_a_missing_base_is_fetched_into_a_throwaway_store(self):
        fork, url = self.fork_without_base(upstream=True)
        before = (self.output("config", "--list", "--local", where=fork),
                  self.output("for-each-ref", where=fork))
        with tempfile.TemporaryDirectory() as scratch:
            result = subprocess.run(
                [sys.executable, "-B", str(CHECK), "--root", str(fork), "--base-url", url],
                capture_output=True, text=True, env=dict(os.environ, TMPDIR=scratch))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(os.listdir(scratch), [])  # the throwaway store was removed
        self.assertIn("4 changed PostgreSQL files match 4 table entries", result.stdout)
        # The repository is as it was: no ref, no config entry, no shallow file,
        # no FETCH_HEAD, and still without the base commit.
        self.assertEqual(self.output("config", "--list", "--local", where=fork), before[0])
        self.assertEqual(self.output("for-each-ref", where=fork), before[1])
        self.assertEqual(self.output("rev-parse", "--is-shallow-repository", where=fork), "false")
        self.assertFalse((fork / ".git" / "FETCH_HEAD").exists())
        absent = subprocess.run(["git", "-C", str(fork), "cat-file", "-e", self.base + "^{commit}"],
                                capture_output=True)
        self.assertNotEqual(absent.returncode, 0)

    def test_the_fetch_takes_trees_only_and_runs_outside_the_repository(self):
        fork, url = self.fork_without_base(upstream=True)
        result, calls = self.git_log("--base-url", url, where=fork)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(all(call.startswith("1 0 :: ") for call in calls), calls)
        fetch = [call for call in calls if " fetch " in call]
        self.assertEqual(len(fetch), 1, calls)
        store = re.search(r"-C (\S+) fetch", fetch[0]).group(1)
        self.assertNotEqual(store, str(fork))
        self.assertEqual(fetch[0], "1 0 :: -C %s fetch --quiet --depth=1 --filter=blob:none %s %s"
                         % (store, url, self.base))
        self.assertEqual([call for call in calls if " diff " in call], [
            "1 0 :: -C %s diff --name-only --no-renames -z %s %s"
            % (store, self.base, self.output("rev-parse", "HEAD", where=fork))])

    def test_a_present_base_is_not_fetched(self):
        result, calls = self.git_log()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse([call for call in calls if " fetch " in call], calls)
        self.assertTrue(all(("-C %s " % self.repo) in call for call in calls), calls)


    def test_unreachable_base_is_reported(self):
        fork, url = self.fork_without_base(upstream=True)
        (fork / ".github/postgres-base").write_text("0" * 40 + "\n")
        for where in (url, "file://" + str(self.home / "missing.git")):
            with self.subTest(url=where):
                result = self.check_on(fork, "--base-url", where)
                self.assertEqual(result.returncode, 2)
                self.assertIn("git fetch failed", result.stderr)

    # Reading RULES §3 alone.

    def test_rules_only_reads_section_three_without_a_diff(self):
        result = self.check("--rules-only")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(),
                         "core allowlist: RULES §3 lists 4 entries in 4 areas")

    def test_the_repositorys_rules_parse(self):
        result = subprocess.run([sys.executable, "-B", str(CHECK), "--rules-only"],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
