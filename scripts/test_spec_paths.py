"""Exercise the spec path check on a small repository built for each case."""

import os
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
    "src/backend/access/lakehouse/fdw.c": "x\n",
    "src/test/lakehouse/fixtures/check.py": "x\n",
    "scripts/tool.py": "x\n",
    ".github/postgres-base": "0" * 40 + "\n",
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
Build output: `src/backend/access/lakehouse/core/target/release/examples/probe`.
Another repository: `src/datafusion/native_tiles/mod.rs`.
Not paths: `config/credentials`, `config/infra`, `config/loadTable`.
A former name and a placeholder: `specs/iceberg`, `specs/lakehouse/retro/mN.md`.
Planned, not built: `src/test/isolation/lakehouse`.
Without quotes: {HERE}, and a directory src/test/lakehouse/.
A link to another site: [upstream](https://example.invalid/x).
A link to this page: [here](#goals).
A titled link: [the tool](../../scripts/tool.py "the tool").
An angled link: [the directory](<../../src/backend/access/lakehouse>).
By reference: see [the fixture] and [the goals][goals].
[the fixture]: ../../src/test/lakehouse/fixtures/check.py
[goals]: #goals "Goals"

```sh
root=src/backend/access/lakehouse
for dep in ./src/lib.rs; do echo "$root/core/anvai-io-plan/$dep"; done
```

## Superseded decisions

Was `src/gone/in-a-section.c`, and so was [that](gone/section.md).

## Not superseded

Is `{HERE}`.

### Decisions superseded on 2026-12-17

Was `src/gone/in-a-level-three-section.c`.

#### Current again

*(Superseded 2026-12-17: was `src/gone/in-a-note.c`, a note
that runs across lines and names `src/gone/second.c` too)* Now `{HERE}`.
*(Superseded 2026-12-17: never closed, and names `src/gone/unclosed.c`

After a blank line `{HERE}` is read again.

```text
*(Superseded 2026-12-17: a note inside a fence)
```
After the backtick fence `{HERE}` is still read.

~~~
## A heading that says superseded inside a tilde fence
~~~
After the tilde fence `{HERE}` is still read.

  ```
  *(Superseded 2026-12-17: a note inside an indented fence, never closed
  ```
After the indented fence `{HERE}` is still read.

*(Superseded 2026-12-17: after the fences, was `src/gone/after-the-fences.c`)*
"""

AFTER = ("After the backtick fence `{here}` is still read.",
         "After the tilde fence `{here}` is still read.",
         "After the indented fence `{here}` is still read.")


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
        result = subprocess.run([sys.executable, str(CHECK), "--root", str(root or self.root)],
                                capture_output=True, text=True)
        self.assertIn(result.returncode, (0, 1, 2), result.stderr)
        return result

    def line_of(self, needle):
        return SPECS_TEXT.split("\n").index(needle) + 1

    def cited(self, path, number=5, spec=OTHER):
        return f"{spec}:{number}: {path}, which is not in the tree"

    def rewrite(self, line, new):
        """Replace one line of the fixture's main spec and commit; return the line's number."""
        self.change({GOALS: SPECS_TEXT.replace(line, new)})
        return self.line_of(line)

    # Agreement.

    def test_agreement(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(),
                         "spec paths: 25 citations resolve (7 exceptions in use)")

    def test_records_and_proposals_are_not_read(self):
        # RECORDS name four paths that are not in the tree, and none is reported.
        for path in ("retro.c", "handoff.c", "session.c", "upstream.c"):
            self.assertNotIn(path, self.check().stderr)

    def test_superseded_text_may_name_former_paths(self):
        for path in ("in-a-section.c", "in-a-level-three-section.c", "in-a-note.c",
                     "second.c", "unclosed.c"):
            self.assertNotIn(path, self.check().stderr)

    # What counts as superseded.

    def test_a_heading_that_negates_the_word_does_not_exempt_its_section(self):
        line = f"Is `{HERE}`."
        for heading in ("## Not superseded", "## Not yet superseded", "## Un-superseded work",
                        "## Unsuperseded"):
            with self.subTest(heading=heading):
                self.setUp()
                gone = line.replace(HERE, "src/gone/negated.c")
                text = SPECS_TEXT.replace("## Not superseded", heading).replace(line, gone)
                self.change({GOALS: text})
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(f"{GOALS}:{self.line_of(line)}: src/gone/negated.c", result.stderr)

    def test_the_word_exempts_a_section_at_any_level_and_in_any_case(self):
        line = "Was `src/gone/in-a-level-three-section.c`."
        # The fixture's own heading, "### Decisions superseded on 2026-12-17", is
        # covered by test_agreement.
        for heading in ("### superseded notes", "# superseded",
                        "## 2. Decisions, superseded on 2026-12-17"):
            with self.subTest(heading=heading):
                self.setUp()
                text = SPECS_TEXT.replace("### Decisions superseded on 2026-12-17", heading)
                self.change({GOALS: text})
                result = self.check()
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn("in-a-level-three-section.c", result.stderr)

    def test_headings_indented_by_up_to_three_spaces_count(self):
        # Such a heading exempts its section when it says superseded, and ends
        # the section when it does not.
        text = (SPECS_TEXT.replace("### Decisions superseded on 2026-12-17",
                                   "  ### Decisions superseded on 2026-12-17")
                .replace("#### Current again", " ### Back, indented by one space"))
        self.change({GOALS: text})
        self.assertEqual(self.check().returncode, 0, "an indented superseded heading exempts")
        line = f"After a blank line `{HERE}` is read again."
        self.change({GOALS: text.replace(line, line.replace(HERE, "src/gone/still-exempt.c"))})
        result = self.check()
        self.assertEqual(result.returncode, 1, "an indented heading ends the section")
        self.assertIn("src/gone/still-exempt.c", result.stderr)

    def test_a_note_needs_its_date(self):
        line = "*(Superseded 2026-12-17: never closed, and names `src/gone/unclosed.c`"
        number = self.rewrite(line, "*(Superseded: never closed, and names `src/gone/undated.c`)*")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: src/gone/undated.c", result.stderr)

    def test_an_unclosed_note_ends_at_a_blank_line(self):
        line = f"After a blank line `{HERE}` is read again."
        number = self.rewrite(line, line.replace(HERE, "src/gone/after-the-blank-line.c"))
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: src/gone/after-the-blank-line.c", result.stderr)

    def test_text_after_a_note_on_the_same_line_is_read(self):
        after = ("that runs across lines and names `src/gone/second.c` too)* "
                 f"Now `{HERE}`.")
        number = self.rewrite(after, after.replace(HERE, "src/gone/after-the-note.c"))
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: src/gone/after-the-note.c", result.stderr)

    def test_a_heading_or_a_note_inside_a_fence_does_not_exempt(self):
        # Each fence carries a superseded heading or a dated note just before
        # the line that must still be read.
        for after in AFTER:
            with self.subTest(after=after):
                self.setUp()
                line = after.format(here=HERE)
                number = self.rewrite(line, line.replace(HERE, "src/gone/after-a-fence.c"))
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(f"{GOALS}:{number}: src/gone/after-a-fence.c", result.stderr)

    # Citations that do not resolve.

    def test_a_missing_path_reports_its_file_line_and_name(self):
        self.change({OTHER: "# Other\n\nText.\n\nSee `src/backend/nope.c` here.\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, "\n".join([
            "spec paths: citations that do not resolve, or exceptions without a citation:",
            "  " + self.cited("src/backend/nope.c")]) + "\n")

    def test_paths_inside_a_fence_are_citations(self):
        number = self.rewrite(LOOP, LOOP + "\npython3 scripts/gone.py")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number + 1}: scripts/gone.py", result.stderr)

    def test_a_shell_variable_and_a_relative_path_are_not_repository_paths(self):
        # "$root/…" is a variable's value, "./src/lib.rs" is relative to a crate.
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_bare_crate_suffix_inside_a_shell_loop_is_reported(self):
        # It reads as a repository-rooted path, so a spec writes "./src/lib.rs".
        number = self.rewrite(LOOP, LOOP.replace("./src/lib.rs", "src/lib.rs"))
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{number}: src/lib.rs", result.stderr)

    def test_an_old_top_level_directory_is_reported(self):
        self.change({OTHER: "# Other\n\nText.\n\nWas `core/Cargo.toml`.\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("core/Cargo.toml"), result.stderr)

    def test_a_path_below_a_file_is_reported(self):
        self.change({OTHER: f"# Other\n\nText.\n\n`{HERE}/x`\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited(HERE + "/x"), result.stderr)

    def test_a_path_inside_a_url_is_not_a_citation(self):
        self.change({OTHER: "# Other\n\nText.\n\n"
                    "https://example.invalid/blob/main/src/backend/nope.c\n"})
        self.assertEqual(self.check().returncode, 0)

    # Links.

    def test_a_link_to_a_missing_file_is_reported(self):
        self.change({OTHER: "# Other\n\nText.\n\nSee [that](gone.md#anchor).\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1],
                         f"  {OTHER}:5: link to gone.md, which is not in the tree")

    def test_a_link_to_a_directory_resolves(self):
        self.change({OTHER: "# Other\n\nSee [the sources](../../src/backend/access/lakehouse).\n"})
        self.assertEqual(self.check().returncode, 0)

    def test_a_titled_link_is_checked(self):
        self.change({OTHER: '# Other\n\nSee [that](gone.md "a title").\n'})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1],
                         f"  {OTHER}:3: link to gone.md, which is not in the tree")

    def test_an_angled_link_is_checked(self):
        self.change({OTHER: "# Other\n\nSee [that](<gone a.md>).\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1],
                         f"  {OTHER}:3: link to gone a.md, which is not in the tree")

    def test_a_reference_definition_is_checked(self):
        for definition in ("[plan]: gone.md", "[plan]: <gone a.md>", '[plan]: gone.md "why"',
                           "  [plan]: gone.md"):
            with self.subTest(definition=definition):
                self.setUp()
                self.change({OTHER: "# Other\n\nSee [the plan].\n\n" + definition + "\n"})
                result = self.check()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn("link to gone", result.stderr.splitlines()[-1])
                self.assertIn(f"{OTHER}:5: link to", result.stderr.splitlines()[-1])

    # Exceptions.

    def test_an_exception_stays_in_use_while_any_of_its_names_is_cited(self):
        self.change({GOALS: SPECS_TEXT.replace(" `config/infra`,", "")})
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_exception_with_no_citation_left_is_reported(self):
        text = SPECS_TEXT.replace(
            "Not paths: `config/credentials`, `config/infra`, `config/loadTable`.",
            "Not a path: `config/loadTable`.")
        self.change({GOALS: text})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1], "  exception no longer used, remove it: "
                         "config/credentials|config/infra "
                         "(a deployment's directory, not a repository path)")

    def test_an_exception_matches_the_whole_citation_only(self):
        self.change({OTHER: "# Other\n\nText.\n\n`config/credentials/extra`\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("config/credentials/extra"), result.stderr)

    def test_the_build_artifact_exception_is_one_directory(self):
        self.change({OTHER: "# Other\n\nText.\n\n`scripts/target/report.md`\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("scripts/target/report.md"), result.stderr)

    def test_an_exception_does_not_excuse_a_missing_link(self):
        self.change({OTHER: "# Other\n\nSee [credentials](config/credentials).\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)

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

    def test_an_uncommitted_path_is_not_in_the_tree(self):
        self.write({OTHER: "# Other\n\nText.\n\nSee `src/backend/uncommitted.c`.\n"})
        (self.root / "src/backend/uncommitted.c").write_text("x\n")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/backend/uncommitted.c"), result.stderr)

    def test_the_repositorys_specs_resolve(self):
        result = subprocess.run([sys.executable, str(CHECK)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("citations resolve (7 exceptions in use)", result.stdout)


if __name__ == "__main__":
    unittest.main()
