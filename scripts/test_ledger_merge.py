"""Exercise the §5 Bash proof against local histories, without GitHub."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


RULES = Path(__file__).resolve().parents[1] / "specs/lakehouse/RULES.md"
PROGRESS = "specs/lakehouse/PROGRESS.md"
ADVICE = "specs/lakehouse/modules/06o-portable-advice.md"
BODY = "alpha\none\ntwo\nthree\nfour\nfive\nend\n"


class LedgerMergeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = dict(PATH=os.environ["PATH"], HOME=tmp.name,
                        GIT_CONFIG_NOSYSTEM="1", GIT_ALLOW_PROTOCOL="file",
                        GIT_AUTHOR_NAME="Fixture", GIT_COMMITTER_NAME="Fixture",
                        GIT_AUTHOR_EMAIL="test@example.invalid",
                        GIT_COMMITTER_EMAIL="test@example.invalid")
        section = RULES.read_text().split("### Reusing green CI and a CLEAN review", 1)[1]
        self.proof = section.split("```bash\n", 1)[1].split("\n```", 1)[0]
        self.git("init", "-q", "-b", "lakehouse-dev")
        self.git("remote", "add", "origin", ".")
        files = [PROGRESS, ADVICE, "code.rs", "other.md", PROGRESS + ".bak"]
        self.base = self.commit(None, dict.fromkeys(files, BODY))
        self.head = self.commit(self.base, dict.fromkeys(files, "authored\n" + BODY))
        self.ci = self.merge(self.base)

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.root, env=self.env, text=True
        ).strip()

    def commit(self, parent, edits, mode="100644"):
        if parent:
            self.git("read-tree", parent)
        for name, content in edits.items():
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(content if isinstance(content, bytes) else content.encode())
            blob = self.git("hash-object", "-w", name)
            self.git("update-index", "--add", "--cacheinfo", mode, blob, name)
        parents = ["-p", parent] if parent else []
        return self.git("commit-tree", self.git("write-tree"), *parents, "-m", "fixture")

    def merge(self, parent, tree=None):
        tree = tree or self.git("merge-tree", "--write-tree", parent, self.head)
        return self.git("commit-tree", tree, "-p", parent, "-p", self.head, "-m", "CI")

    def check(self, allowed, target, *, ci=None, status="MERGEABLE", review=None):
        self.git("update-ref", "refs/heads/lakehouse-dev", target)
        env = dict(self.env, head=self.head, tested_head=self.head, ci_merge=ci or self.ci,
                   review_head=review or self.head, review_base=self.base, mergeable=status)
        result = subprocess.run(["bash", "-c", self.proof], cwd=self.root, env=env,
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode == 0, allowed, result.stdout + result.stderr)

    def test_unchanged_and_disjoint(self):
        self.check(True, self.base)
        self.check(True, self.commit(self.base, {"extra": BODY}))

    def test_only_two_exact_paths(self):
        for path in [PROGRESS, ADVICE, "code.rs", "other.md", PROGRESS + ".bak"]:
            with self.subTest(path=path):
                self.check(path in (PROGRESS, ADVICE),
                           self.commit(self.base, {path: BODY + "later\n"}))

    def test_both_ledgers_before_or_after_ci(self):
        target = self.commit(self.base, dict.fromkeys([PROGRESS, ADVICE], BODY + "later\n"))
        self.check(True, target)
        self.check(True, target, ci=self.merge(target))
        for status in ["UNKNOWN", "CONFLICTING", ""]:
            self.check(False, target, status=status)
        self.check(False, target, review=self.base)
        for path in [PROGRESS, "code.rs"]:
            wrong = self.commit(self.head, {path: "wrong"})
            self.check(False, target, ci=self.merge(self.base, self.git("rev-parse", wrong + "^{tree}")))

    def test_binary_bytes_after_the_text_prefix(self):
        # Git can classify both versions as text after sampling only the prefix.
        for path in (PROGRESS, ADVICE):
            for suffix in (b"\x00", b"\xff"):
                with self.subTest(path=path, suffix=suffix):
                    text = BODY + "text" * 4096
                    content = text.encode() + suffix
                    self.check(False, self.commit(self.base, {path: content}))

    def test_conflict_or_changed_mode(self):
        self.check(False, self.commit(self.base, {ADVICE: "other\n" + BODY}))
        self.check(False, self.commit(self.base, {ADVICE: BODY + "later\n"}, "100755"))


if __name__ == "__main__":
    unittest.main()
