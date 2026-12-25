"""Unit tests of src/backend/access/lakehouse/third_party_notices.py."""
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "third_party_notices",
    Path(__file__).resolve().parents[1] / "src/backend/access/lakehouse/third_party_notices.py")
notices = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(notices)

APACHE = "                Apache License\n          Version 2.0, January 2004\n"


class Tree:
    """A cargo metadata document over package directories made on the spot."""

    def __init__(self, tmp):
        self.tmp, self.packages, self.nodes = Path(tmp), [], []
        self.add("pgdatalake-core", None, {})
        self.add("workspace-sibling", None, {})
        self.members = [p["id"] for p in self.packages]

    def add(self, name, licence, files, deps=()):
        directory = self.tmp / name
        directory.mkdir()
        for entry, text in files.items():
            (directory / entry).write_text(text)
        self.packages.append({"id": f"id:{name}", "name": name, "version": "1.0.0", "license": licence,
                              "repository": f"https://example.test/{name}",
                              "manifest_path": str(directory / "Cargo.toml")})
        self.nodes.append({"id": f"id:{name}", "deps": [
            {"pkg": f"id:{dep}", "dep_kinds": [{"kind": kind}]} for dep, kind in deps]})

    def link(self, name, deps):
        node = next(n for n in self.nodes if n["id"] == f"id:{name}")
        node["deps"] += [{"pkg": f"id:{dep}", "dep_kinds": [{"kind": kind}]} for dep, kind in deps]

    def render(self):
        return notices.render(notices.closure(
            {"packages": self.packages, "resolve": {"nodes": self.nodes},
             "workspace_members": self.members}))


class NoticesTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.tree = Tree(self.dir.name)

    def test_lists_normal_and_build_dependencies_and_their_files(self):
        t = self.tree
        t.add("alpha", "MIT OR Apache-2.0", {"LICENSE-MIT": "MIT text\n", "LICENSE-APACHE": APACHE,
                                              "README.md": "not a licence\n"}, [("deep", None)])
        t.add("deep", "Unicode-3.0", {"LICENSE": "Unicode text\n"})
        t.add("builder", "Zlib", {"COPYING": "zlib text\n"})
        t.add("test-only", "MIT", {"LICENSE": "never listed\n"})
        t.add("sibling-only", "MIT", {"LICENSE": "never listed\n"})
        t.link("pgdatalake-core", [("alpha", None), ("builder", "build"), ("test-only", "dev"),
                                   ("workspace-sibling", None)])
        t.link("workspace-sibling", [("sibling-only", None)])
        text = t.render()
        self.assertIn("built from the 4 third-party Rust crates", text)
        for wanted in ("alpha 1.0.0\nLicence: MIT OR Apache-2.0\nSource: https://example.test/alpha",
                       "--- LICENSE-MIT ---\n\nMIT text\n", "--- LICENSE-APACHE ---",
                       "deep 1.0.0", "Unicode text", "builder 1.0.0", "zlib text",
                       "sibling-only 1.0.0"):
            self.assertIn(wanted, text)
        for unwanted in ("test-only", "not a licence", "pgdatalake-core 1.0.0", "workspace-sibling 1.0.0"):
            self.assertNotIn(unwanted, text)
        self.assertLess(text.index("alpha 1.0.0"), text.index("builder 1.0.0"))

    def test_a_crate_without_a_file_points_at_the_apache_text(self):
        t = self.tree
        t.add("apache-avro", "Apache-2.0", {})
        t.add("holder", "Apache-2.0", {"LICENSE": APACHE})
        t.link("pgdatalake-core", [("apache-avro", None), ("holder", None)])
        self.assertIn("stands in this file under holder 1.0.0, file LICENSE.", t.render())

    def refused(self, text):
        with self.assertRaises(ValueError) as caught:
            self.tree.render()
        self.assertIn(text, str(caught.exception))

    def test_refusals(self):
        cases = [
            ("no-expression", None, {"LICENSE": "x"}, "no-expression 1.0.0: no licence expression"),
            ("new-licence", "MIT OR GPL-3.0-only", {"LICENSE": "x"}, "licence not in the known list: GPL-3.0-only"),
            ("no-file", "MIT", {}, "no-file 1.0.0: the package carries no licence file"),
            ("flatbuffers", "MIT", {}, "flatbuffers 1.0.0: the package carries no licence file"),
            ("apache-avro", "Apache-2.0", {"LICENSE": APACHE}, "is listed in WITHOUT_FILE but carries a licence file"),
            ("flatbuffers", "Apache-2.0", {}, "no package carries the Apache License text"),
        ]
        for name, licence, files, message in cases:
            with self.subTest(name=name, licence=licence):
                self.setUp()
                self.tree.add(name, licence, files)
                self.tree.link("pgdatalake-core", [(name, None)])
                self.refused(message)

    def test_expression_identifiers(self):
        self.assertEqual(notices.licence_ids("Apache-2.0 WITH LLVM-exception OR (MIT/ISC) AND Zlib"),
                         ["Apache-2.0", "LLVM-exception", "MIT", "ISC", "Zlib"])

    def test_refusal_writes_nothing(self):
        out = Path(self.dir.name) / "out.txt"
        original = notices.cargo_metadata
        self.tree.add("no-file", "MIT", {})
        self.tree.link("pgdatalake-core", [("no-file", None)])
        notices.cargo_metadata = lambda _: {"packages": self.tree.packages,
                                             "resolve": {"nodes": self.tree.nodes},
                                             "workspace_members": self.tree.members}
        try:
            with open(os.devnull, "w") as quiet:
                import contextlib
                with contextlib.redirect_stderr(quiet):
                    self.assertEqual(notices.main(["--manifest-dir", self.dir.name, "--out", str(out)]), 1)
        finally:
            notices.cargo_metadata = original
        self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
