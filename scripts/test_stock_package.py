#!/usr/bin/env python3
"""scripts/stock_package.sh checks required arguments and reads pg-images strictly.

The package workflow builds and verifies the majors the script prints. A
line the script skipped would drop a major from both sets of jobs with every
check green, so every malformed file is refused. Every case runs under each
of sh, dash and bash that is installed: the script must not depend on a
shell that carries "set -e" into command substitutions (bash does not,
outside POSIX mode). No Docker is needed.
"""
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IMAGES = os.path.join(ROOT, "src/backend/access/lakehouse/stock/docker/pg-images")


CANDIDATES = ("sh", "dash", "bash")
SHELLS = [s for s in CANDIDATES if shutil.which(s)]
MAJORS = ("17", "18", "19")
# every subcommand that needs no Docker and reads pg-images
READERS = [["majors"]] + [["compose-env", m] for m in MAJORS]


def run(shell, text, *args):
    """The script under one shell; text (str or bytes) replaces pg-images, None keeps it."""
    env = dict(os.environ)
    env.pop("STOCK_PG_IMAGES", None)
    cmd = [shell, "scripts/stock_package.sh", *args]
    if text is None:
        return subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
    with tempfile.NamedTemporaryFile("wb", suffix=".pg-images") as f:
        f.write(text if isinstance(text, bytes) else text.encode())
        f.flush()
        env["STOCK_PG_IMAGES"] = f.name
        return subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)


class PgImages(unittest.TestCase):
    def setUp(self):
        with open(IMAGES) as f:
            self.good = f.read()
        self.lines = self.good.splitlines()
        self.at = {l.split()[0]: i for i, l in enumerate(self.lines) if l[:1].isdigit()}

    def with_line(self, major, change):
        lines = list(self.lines)
        new = change(lines[self.at[major]])
        if new is None:
            del lines[self.at[major]]
        else:
            lines[self.at[major]] = new
        return "\n".join(lines) + "\n"

    def test_a_shell_ran(self):
        self.assertIn("sh", SHELLS)
        print("shells the cases run under: %s" % " ".join(SHELLS))
        for shell in CANDIDATES:
            if shell not in SHELLS:
                print("NOTE: %s is not installed; its cases did not run" % shell)

    def test_committed_file(self):
        self.assertEqual(sorted(self.at), list(MAJORS))
        for shell in SHELLS:
            with self.subTest(shell=shell):
                r = run(shell, None, "majors")
                self.assertEqual((r.returncode, r.stdout), (0, "[17,18,19]\n"), r.stderr)
                for major in MAJORS:
                    r = run(shell, self.good, "compose-env", major)
                    self.assertEqual(r.returncode, 0, r.stderr)
                    self.assertIn("PG_IMAGE=" + self.lines[self.at[major]].split()[1] + "\n", r.stdout)
                    self.assertIn("STOCK_PG_MAJOR=%s\n" % major, r.stdout)

    def test_accepted_forms(self):
        cases = {
            "no final newline": self.good.rstrip("\n"),
            "empty lines": "\n" + self.good.replace("\n", "\n\n"),
            "comment without a space": "#note\n" + self.good,
        }
        for name, text in cases.items():
            for shell in SHELLS:
                with self.subTest(case=name, shell=shell):
                    r = run(shell, text, "majors")
                    self.assertEqual((r.returncode, r.stdout), (0, "[17,18,19]\n"), r.stderr)

    def test_malformed_files_are_refused(self):
        line18 = self.lines[self.at["18"]]
        cases = {
            "tab for the space": self.with_line("18", lambda l: l.replace(" ", "\t", 1)),
            "leading space": self.with_line("18", lambda l: " " + l),
            "no space": self.with_line("18", lambda l: l.replace(" ", "", 1)),
            "two spaces": self.with_line("18", lambda l: l.replace(" ", "  ", 1)),
            "trailing space": self.with_line("17", lambda l: l + " "),
            "carriage returns": self.good.replace("\n", "\r\n"),
            "line deleted": self.with_line("17", lambda l: None),
            "default major deleted": self.with_line("19", lambda l: None),
            "major twice": self.good + line18 + "\n",
            "major twice, another digest": self.good + line18[:-1] + ("0" if line18[-1] != "0" else "1") + "\n",
            "another major": self.good + line18.replace("18", "16") + "\n",
            "tag of another major": self.with_line("18", lambda l: l.replace("postgres:18", "postgres:17")),
            "short digest": self.with_line("18", lambda l: l[:-1]),
            "upper-case digest": self.with_line("18", lambda l: l[:-1] + "A"),
            "tag without digest": self.with_line("18", lambda l: "18 postgres:18"),
            "indented comment": self.good + " # note\n",
            "words": self.good + "postgres 18\n",
            # three good lines, then one that cannot be read: each major's own
            # line is fine, so only a reader that stops on any bad line refuses
            "a bad line after three good ones": self.good + "garbage\n",
            "a line of spaces": self.good + "   \n",
            "a line continued with a backslash": self.with_line(
                "18", lambda l: l.replace(" ", " \\\n", 1)),
            "a line split by a backslash": self.with_line(
                "18", lambda l: l[:-10] + "\\\n" + l[-10:]),
            "a NUL byte in the major": self.with_line("18", lambda l: l[0] + "\0" + l[1:]),
            "a NUL byte after the digest": self.with_line("18", lambda l: l + "\0"),
            "a NUL byte in a comment": "# a\0b\n" + self.good,
            "empty": "",
            "comments only": "# nothing\n",
        }
        for name, text in cases.items():
            for shell in SHELLS:
                for args in READERS:
                    with self.subTest(case=name, shell=shell, args=args):
                        r = run(shell, text, *args)
                        self.assertNotEqual(r.returncode, 0, r.stdout)
                        self.assertEqual(r.stdout, "")
                        self.assertIn("FAIL: ", r.stderr)

    def test_messages_name_the_file_read(self):
        for shell in SHELLS:
            with self.subTest(shell=shell):
                r = run(shell, self.good + "garbage\n", "majors")
                self.assertIn(".pg-images line ", r.stderr)
                r = run(shell, None, "majors")
                self.assertEqual(r.stderr, "")

    def test_default_major_must_equal_the_dockerfile(self):
        other = self.with_line("19", lambda l: l[:-1] + ("0" if l[-1] != "0" else "1"))
        for shell in SHELLS:
            for args in (["majors"], ["compose-env", "19"]):
                with self.subTest(shell=shell, args=args):
                    r = run(shell, other, *args)
                    self.assertNotEqual(r.returncode, 0)
                    self.assertEqual(r.stdout, "")
                    self.assertIn("Dockerfile", r.stderr)

    def test_missing_or_empty_required_argument_fails(self):
        # Use an existing directory so even a missed label check cannot
        # get past collect's mkdir.
        cases = [
            (["compose-env"], "compose-env needs a PostgreSQL major"),
            (["notices"], "notices needs a tarball"),
            (["collect"], "collect needs a new directory"),
            (["collect", "."], "collect needs a version label"),
            (["verify"], "verify needs the directory collect wrote"),
        ]
        for shell in SHELLS:
            for prefix, message in cases:
                for args in (prefix, [*prefix, ""]):
                    with self.subTest(shell=shell, args=args):
                        r = run(shell, None, *args)
                        self.assertNotEqual(r.returncode, 0, r.stderr)
                        self.assertEqual(r.stdout, "")
                        self.assertIn(message, r.stderr)

    def test_compose_env_refuses_other_majors(self):
        for shell in SHELLS:
            for major in ("16", "", "19 x", "17 18"):
                with self.subTest(shell=shell, major=major):
                    r = run(shell, self.good, "compose-env", major)
                    self.assertNotEqual(r.returncode, 0)
                    self.assertEqual(r.stdout, "")

    def test_an_unreadable_file_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            for shell in SHELLS:
                for path in (d, os.path.join(d, "absent")):
                    for args in READERS:
                        with self.subTest(shell=shell, path=os.path.basename(path), args=args):
                            env = dict(os.environ, STOCK_PG_IMAGES=path)
                            r = subprocess.run([shell, "scripts/stock_package.sh", *args], cwd=ROOT,
                                               env=env, capture_output=True, text=True)
                            self.assertNotEqual(r.returncode, 0)
                            self.assertEqual(r.stdout, "")
                            self.assertIn("FAIL: cannot read", r.stderr)


if __name__ == "__main__":
    unittest.main()
