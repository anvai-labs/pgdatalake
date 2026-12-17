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
    SPECS + "modules/01a-module.md": "# Module\n\nSee `scripts/tool.py`.\n",
}
SPECS_TEXT = f"""# Goals

Code lives in `src/backend/access/lakehouse/` and in `src/backend/access/lakehouse/fdw.c`.
Run `scripts/tool.py` (see [the fixture](../../src/test/lakehouse/fixtures/check.py)).
Shell variables: "$core/Cargo.toml" and `$core/target/debug/examples/lib.so`.
Build output: `src/backend/access/lakehouse/core/target/release/examples/probe`.
Another repository: `src/datafusion/native_tiles/mod.rs` and `src/lib.rs`.
Not paths: `config/credentials`, `config/infra`, `config/loadTable`.
A former name and a placeholder: `specs/iceberg`, `specs/lakehouse/retro/mN.md`.
Planned, not built: `src/test/isolation/lakehouse`.
Without quotes: src/backend/access/lakehouse/fdw.c, and a directory src/test/lakehouse/.
A link to another site: [upstream](https://example.invalid/x).
A link to this page: [here](#goals).

## Superseded decisions

Was `src/gone/in-a-section.c`, and so was [that](gone/section.md).

## Current

*(Superseded 2026-12-17: was `src/gone/in-a-note.c`, a note
that runs across lines and names `src/gone/second.c` too)* Now `src/backend/access/lakehouse/fdw.c`.
"""


class SpecPathsTest(unittest.TestCase):
    def setUp(self):
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        self.root = Path(tempdir.name)
        subprocess.run(["git", "init", "-q", "-b", "main", str(self.root)], check=True)
        self.write({**CODE, **RECORDS, GOALS: SPECS_TEXT, SPECS + "other.md": "# Other\n\nText.\n"})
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

    def cited(self, path, number=5):
        return f"{SPECS}other.md:{number}: {path}, which is not in the tree"

    # Agreement.

    def test_agreement(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(),
                         "spec paths: 17 citations resolve (7 exceptions in use)")

    def test_records_and_proposals_are_not_read(self):
        # RECORDS name five paths that are not in the tree, and none is reported.
        for path in ("retro.c", "handoff.c", "session.c", "upstream.c"):
            self.assertNotIn(path, self.check().stderr)

    def test_superseded_text_may_name_former_paths(self):
        for path in ("in-a-section.c", "in-a-note.c", "second.c"):
            self.assertNotIn(path, self.check().stderr)

    # Citations that do not resolve.

    def test_a_missing_path_reports_its_file_line_and_name(self):
        self.change({SPECS + "other.md": "# Other\n\nText.\n\nSee `src/backend/nope.c` here.\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, "\n".join([
            "spec paths: citations that do not resolve, or exceptions without a citation:",
            "  " + self.cited("src/backend/nope.c", 5)]) + "\n")

    def test_text_after_a_note_on_the_same_line_is_read(self):
        after = ("that runs across lines and names `src/gone/second.c` too)* "
                 "Now `src/backend/access/lakehouse/fdw.c`.")
        gone = after.replace("src/backend/access/lakehouse/fdw.c", "src/gone/after-the-note.c")
        self.change({GOALS: SPECS_TEXT.replace(after, gone)})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"{GOALS}:{self.line_of(after)}: src/gone/after-the-note.c", result.stderr)

    def test_a_shell_variable_is_not_a_path(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("$core", result.stderr)

    def test_an_old_top_level_directory_is_reported(self):
        self.change({SPECS + "other.md": "# Other\n\nText.\n\nWas `core/Cargo.toml`.\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("core/Cargo.toml", 5), result.stderr)

    def test_a_path_below_a_file_is_reported(self):
        self.change({SPECS + "other.md":
                     "# Other\n\nText.\n\n`src/backend/access/lakehouse/fdw.c/x`\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/backend/access/lakehouse/fdw.c/x", 5), result.stderr)

    def test_a_path_inside_a_url_is_not_a_citation(self):
        self.change({SPECS + "other.md": "# Other\n\nText.\n\n"
                    "https://example.invalid/blob/main/src/backend/nope.c\n"})
        self.assertEqual(self.check().returncode, 0)

    # Links.

    def test_a_link_to_a_missing_file_is_reported(self):
        self.change({SPECS + "other.md": "# Other\n\nText.\n\nSee [that](gone.md#anchor).\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr.splitlines()[-1],
                         f"  {SPECS}other.md:5: link to gone.md, which is not in the tree")

    def test_a_link_to_a_directory_resolves(self):
        self.change({SPECS + "other.md":
                     "# Other\n\nSee [the sources](../../src/backend/access/lakehouse).\n"})
        self.assertEqual(self.check().returncode, 0)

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
        self.change({SPECS + "other.md": "# Other\n\nText.\n\n`config/credentials/extra`\n"})
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("config/credentials/extra", 5), result.stderr)

    def test_an_exception_does_not_excuse_a_missing_link(self):
        self.change({SPECS + "other.md": "# Other\n\nSee [credentials](config/credentials).\n"})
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
        self.write({SPECS + "other.md": "# Other\n\nText.\n\nSee `src/backend/uncommitted.c`.\n"})
        (self.root / "src/backend/uncommitted.c").write_text("x\n")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(self.cited("src/backend/uncommitted.c", 5), result.stderr)

    def test_the_repositorys_specs_resolve(self):
        result = subprocess.run([sys.executable, str(CHECK)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("citations resolve (7 exceptions in use)", result.stdout)


if __name__ == "__main__":
    unittest.main()
