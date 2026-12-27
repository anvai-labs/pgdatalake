#!/usr/bin/env python3
"""scripts/stock_package.sh reads pg-images strictly.

The package workflow builds and verifies the majors the script prints. A
line the script skipped would drop a major from both sets of jobs with every
check green, so every malformed file is refused. No Docker is needed.
"""
import os
import subprocess
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
IMAGES = os.path.join(ROOT, "src/backend/access/lakehouse/stock/docker/pg-images")


def run(text, *args):
    with tempfile.NamedTemporaryFile("wb", suffix=".pg-images") as f:
        f.write(text.encode())
        f.flush()
        env = dict(os.environ, STOCK_PG_IMAGES=f.name)
        return subprocess.run(["sh", "scripts/stock_package.sh", *args], cwd=ROOT, env=env,
                              capture_output=True, text=True)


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

    def test_committed_file(self):
        self.assertEqual(sorted(self.at), ["17", "18", "19"])
        r = subprocess.run(["sh", "scripts/stock_package.sh", "majors"], cwd=ROOT,
                           capture_output=True, text=True)
        self.assertEqual((r.returncode, r.stdout), (0, "[17,18,19]\n"), r.stderr)
        r = run(self.good, "compose-env", "18")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("PG_IMAGE=" + self.lines[self.at["18"]].split()[1] + "\n", r.stdout)
        self.assertIn("STOCK_PG_MAJOR=18\n", r.stdout)

    def test_no_final_newline_is_read(self):
        r = run(self.good.rstrip("\n"), "majors")
        self.assertEqual((r.returncode, r.stdout), (0, "[17,18,19]\n"), r.stderr)

    def test_malformed_files_are_refused(self):
        cases = {
            "tab for the space": self.with_line("18", lambda l: l.replace(" ", "\t", 1)),
            "leading space": self.with_line("18", lambda l: " " + l),
            "no space": self.with_line("18", lambda l: l.replace(" ", "", 1)),
            "two spaces": self.with_line("18", lambda l: l.replace(" ", "  ", 1)),
            "trailing space": self.with_line("17", lambda l: l + " "),
            "carriage returns": self.good.replace("\n", "\r\n"),
            "line deleted": self.with_line("17", lambda l: None),
            "default major deleted": self.with_line("19", lambda l: None),
            "major twice": self.good + self.lines[self.at["18"]] + "\n",
            "another major": self.good + self.lines[self.at["18"]].replace("18", "16") + "\n",
            "tag of another major": self.with_line("18", lambda l: l.replace("postgres:18", "postgres:17")),
            "short digest": self.with_line("18", lambda l: l[:-1]),
            "upper-case digest": self.with_line("18", lambda l: l[:-1] + "A"),
            "tag without digest": self.with_line("18", lambda l: "18 postgres:18"),
            "indented comment": self.good + " # note\n",
            "words": self.good + "postgres 18\n",
            "empty": "",
            "comments only": "# nothing\n",
        }
        for name, text in cases.items():
            for args in (["majors"], ["compose-env", "19"]):
                with self.subTest(case=name, args=args):
                    r = run(text, *args)
                    self.assertNotEqual(r.returncode, 0, r.stdout)
                    self.assertEqual(r.stdout, "")
                    self.assertIn("FAIL: ", r.stderr)

    def test_default_major_must_equal_the_dockerfile(self):
        other = self.with_line("19", lambda l: l[:-1] + ("0" if l[-1] != "0" else "1"))
        r = run(other, "majors")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("Dockerfile", r.stderr)

    def test_compose_env_refuses_other_majors(self):
        for major in ("16", "", "19 x", "17 18"):
            with self.subTest(major=major):
                r = run(self.good, "compose-env", major)
                self.assertNotEqual(r.returncode, 0)
                self.assertEqual(r.stdout, "")


if __name__ == "__main__":
    unittest.main()
