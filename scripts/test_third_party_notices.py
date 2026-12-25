"""Unit tests of src/backend/access/lakehouse/third_party_notices.py."""
import importlib.util
import io
import os
import subprocess
import tarfile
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
            (directory / entry).parent.mkdir(parents=True, exist_ok=True)
            (directory / entry).write_bytes(text if isinstance(text, bytes) else text.encode())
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

    def fresh(self):
        """Another tree, in a directory of its own."""
        return Tree(tempfile.mkdtemp(dir=self.dir.name))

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
        self.assertIn("names the 4 third-party Rust crates below.", text)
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

    def test_every_licence_file_name_at_any_depth_with_its_own_text(self):
        t = self.tree
        t.add("names", "MIT", {
            "NOTICE": "notice text\n", "LICENCE.txt": "licence text\n", "UNLICENSE": "unlicense text\n",
            "COPYRIGHT": "copyright text\n", "license-mit.md": "lower case text\n",
            "LICENSE": "first line\nsecond line\n", "CRLF-not-a-licence": "left out\n",
            "COPYING.crlf": b"one\r\ntwo\r\n", "src/tables/LICENSE-UNICODE": "unicode tables text\n",
            "LICENSE-dir/inner.txt": "inside a directory named like a licence\n",
        })
        t.link("pgdatalake-core", [("names", None)])
        text = t.render()
        for wanted in ("notice text", "licence text", "unlicense text", "copyright text", "lower case text",
                       "first line\nsecond line\n", "one\r\ntwo\n",
                       f"--- {os.path.join('src', 'tables', 'LICENSE-UNICODE')} ---\n\nunicode tables text"):
            self.assertIn(wanted, text)
        self.assertNotIn("left out", text)
        self.assertNotIn("inside a directory", text)
        self.assertNotIn("--- LICENSE-dir", text)

    def test_two_versions_of_a_crate_and_a_dependency_of_two_kinds(self):
        t = self.tree
        t.add("twice", "MIT", {"LICENSE": "older\n"})
        t.packages.append({**t.packages[-1], "id": "id:twice2", "version": "0.9.0",
                           "manifest_path": t.packages[-1]["manifest_path"]})
        t.nodes.append({"id": "id:twice2", "deps": []})
        t.add("both-kinds", "MIT", {"LICENSE": "both\n"})
        t.link("pgdatalake-core", [("twice", None), ("twice2", None)])
        t.nodes[0]["deps"].append({"pkg": "id:both-kinds", "dep_kinds": [{"kind": "dev"}, {"kind": None}]})
        text = t.render()
        self.assertIn("names the 3 third-party", text)
        self.assertLess(text.index("twice 0.9.0"), text.index("twice 1.0.0"))
        self.assertIn("both-kinds 1.0.0", text)

    def test_the_apache_pointer_names_a_file_that_opens_with_the_licence(self):
        t = self.tree
        t.add("aaa", "MIT", {"LICENSE": "MIT, which mentions the Apache License in passing\n"})
        t.add("apache-avro", "Apache-2.0", {})
        t.add("holder", "MIT OR Apache-2.0", {"LICENSE-APACHE": APACHE, "LICENSE-A-MIT": "MIT text\n"})
        t.link("pgdatalake-core", [("aaa", None), ("apache-avro", None), ("holder", None)])
        self.assertIn("stands in this file under holder 1.0.0, file LICENSE-APACHE.", t.render())

    def test_refuses_a_file_that_is_not_utf8_and_two_roots(self):
        t = self.tree
        t.add("bytes", "MIT", {"LICENSE": b"\xff\xfe broken"})
        t.link("pgdatalake-core", [("bytes", None)])
        self.refused("bytes 1.0.0: LICENSE is not UTF-8")
        t.packages.append({**t.packages[0], "id": "id:second-root"})
        t.members.append("id:second-root")
        self.refused("expected one workspace member named pgdatalake-core, found 2")

    def test_cargo_is_asked_for_the_locked_set_of_this_platform(self):
        calls = []

        def run(command, **_):
            calls.append(command)
            out = "host: test-triple\n" if command[0] == "rustc" else "{}"
            return subprocess.CompletedProcess(command, 0, stdout=out)
        original, notices.subprocess.run = notices.subprocess.run, run
        try:
            self.assertEqual(notices.cargo_metadata(self.dir.name), {})
        finally:
            notices.subprocess.run = original
        self.assertEqual(calls[1], ["cargo", "metadata", "--format-version", "1", "--locked",
                                    "--filter-platform", "test-triple"])

    def test_a_licence_text_cannot_pass_for_an_entry(self):
        # every licence file of the crate is looked at: the first, and the last
        for files, named in (({"LICENSE": "text\nLicence: not an entry\n", "NOTICE": "plain\n"}, "LICENSE"),
                             ({"LICENSE": "plain\n", "NOTICE": "text\nLicence: not an entry\n"}, "NOTICE")):
            with self.subTest(files=files):
                tree = self.fresh()
                tree.add("tricky", "MIT", files)
                tree.link("pgdatalake-core", [("tricky", None)])
                with self.assertRaises(ValueError) as caught:
                    tree.render()
                self.assertIn(f"tricky 1.0.0: a line of {named} opens like an entry's licence line",
                              str(caught.exception))

    def test_nothing_written_on_one_line_holds_a_line_end(self):
        for end in ("\n", "\r", "\0"):
            for field, key, value in (("name", "name", f"bro{end}ken"),
                                      ("version", "version", f"1.0{end}.0"),
                                      ("licence expression", "license", f"MIT{end}OR Apache-2.0"),
                                      ("repository", "repository", f"https://example.test/x{end}Licence: MIT")):
                if end == "\0" and field == "licence expression":
                    continue    # refused before this, as an unknown licence
                with self.subTest(end=end, field=field):
                    tree = self.fresh()
                    tree.add("broken", "MIT", {"LICENSE": "x\n"})
                    tree.link("pgdatalake-core", [("broken", None)])
                    tree.packages[-1][key] = value
                    with self.assertRaises(ValueError) as caught:
                        tree.render()
                    self.assertIn(f"its {field} holds a line end", str(caught.exception))
        # a crate without a repository is no reason to skip the others, nor the first entry
        tree = self.fresh()
        tree.add("aaa-first", "MIT", {"LICENSE": "x\n"})
        tree.add("later", "MIT", {"LICENSE": "x\n"})
        tree.link("pgdatalake-core", [("aaa-first", None), ("later", None)])
        tree.packages[-2]["repository"] = None
        tree.packages[-1]["version"] = "1.0\n.0"
        with self.assertRaises(ValueError) as caught:
            tree.render()
        self.assertIn("its version holds a line end", str(caught.exception))
        tree.packages[-1]["version"] = "1.0.0"
        tree.packages[-2]["name"] = "aaa\nfirst"
        with self.assertRaises(ValueError) as caught:
            tree.render()
        self.assertIn("its name holds a line end", str(caught.exception))
        tree.packages[-2]["name"] = "aaa-first"
        self.assertIn("aaa-first 1.0.0\nLicence: MIT\n=", tree.render())

    def test_a_licence_file_path_or_text_cannot_add_a_line(self):
        tree = self.fresh()
        tree.add("pathy", "MIT", {"sub\nLicence: MIT/LICENSE": "x\n"})
        tree.link("pgdatalake-core", [("pathy", None)])
        with self.assertRaises(ValueError) as caught:
            tree.render()
        self.assertIn("pathy 1.0.0: its licence file path holds a line end", str(caught.exception))
        tree = self.fresh()
        tree.add("nul", "MIT", {"LICENSE": "x\0Licence: MIT\n"})
        tree.link("pgdatalake-core", [("nul", None)])
        with self.assertRaises(ValueError) as caught:
            tree.render()
        self.assertIn("nul 1.0.0: LICENSE holds a NUL", str(caught.exception))

    def test_the_count_of_licence_lines_is_the_count_of_entries(self):
        tree = self.fresh()
        tree.add("named", "MIT", {"LICENSE": "x\n"})
        tree.link("pgdatalake-core", [("named", None)])
        tree.packages[-1]["name"] = "Licence:"
        with self.assertRaises(ValueError) as caught:
            tree.render()
        self.assertIn("lines open like an entry's licence line, for", str(caught.exception))

    def test_the_library_notices_are_the_toolchains_file(self):
        self.assertEqual(notices.LIBRARY_NOTICES, Path("share/doc/rust/COPYRIGHT-library.html"))
        root = Path(self.dir.name) / "sysroot"
        with self.assertRaises(ValueError):
            notices.library_notices(root)
        (root / notices.LIBRARY_NOTICES).parent.mkdir(parents=True)
        (root / notices.LIBRARY_NOTICES).write_text("")
        with self.assertRaises(ValueError):
            notices.library_notices(root)
        (root / notices.LIBRARY_NOTICES).write_text("<html>std</html>")
        self.assertEqual(notices.library_notices(root), root / notices.LIBRARY_NOTICES)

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
                    self.assertEqual(notices.main(["--manifest-dir", self.dir.name, "--out", str(out),
                                                   "--library-out", str(out) + ".html"]), 1)
        finally:
            notices.cargo_metadata = original
        self.assertFalse(out.exists())
        self.assertFalse(Path(str(out) + ".html").exists())

    def test_a_toolchain_without_library_notices_writes_nothing(self):
        out = Path(self.dir.name) / "out.txt"
        self.tree.add("one", "MIT", {"LICENSE": "x\n"})
        self.tree.link("pgdatalake-core", [("one", None)])
        saved = notices.cargo_metadata, notices.sysroot
        notices.cargo_metadata = lambda _: {"packages": self.tree.packages,
                                             "resolve": {"nodes": self.tree.nodes},
                                             "workspace_members": self.tree.members}
        notices.sysroot = lambda _: Path(self.dir.name) / "no-sysroot"
        try:
            import contextlib
            with open(os.devnull, "w") as quiet, contextlib.redirect_stderr(quiet):
                self.assertEqual(notices.main(["--manifest-dir", self.dir.name, "--out", str(out),
                                               "--library-out", str(out) + ".html"]), 1)
        finally:
            notices.cargo_metadata, notices.sysroot = saved
        self.assertFalse(out.exists())
        self.assertFalse(Path(str(out) + ".html").exists())

    def test_main_writes_both_files(self):
        out, library = Path(self.dir.name) / "o" / "out.txt", Path(self.dir.name) / "o" / "lib.html"
        root = Path(self.dir.name) / "sysroot"
        (root / notices.LIBRARY_NOTICES).parent.mkdir(parents=True)
        (root / notices.LIBRARY_NOTICES).write_bytes(b"<html>std\r\n</html>")
        self.tree.add("one", "MIT", {"LICENSE": b"a\r\nb\r\n"})
        self.tree.link("pgdatalake-core", [("one", None)])
        saved = notices.cargo_metadata, notices.sysroot
        notices.cargo_metadata = lambda _: {"packages": self.tree.packages,
                                             "resolve": {"nodes": self.tree.nodes},
                                             "workspace_members": self.tree.members}
        notices.sysroot = lambda _: root
        try:
            self.assertEqual(notices.main(["--manifest-dir", self.dir.name, "--out", str(out),
                                           "--library-out", str(library)]), 0)
        finally:
            notices.cargo_metadata, notices.sysroot = saved
        self.assertIn(b"a\r\nb\n", out.read_bytes())
        self.assertEqual(library.read_bytes(), b"<html>std\r\n</html>")


GOOD = ("Third-party notices\n\nThe locked dependency set of the module names the 2 third-party Rust crates below.\n"
        "more\n" + "x 1\nLicence: MIT\n" * 2)
DOC = "usr/share/doc/postgresql-doc-19/extension/"


class TarballCheckTest(unittest.TestCase):
    """`stock_package.sh notices`, the check `collect` makes, under sh."""

    def check(self, members):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "package.tar.gz"
            with tarfile.open(path, "w:gz") as tar:
                for name, text in members:
                    info = tarfile.TarInfo(name)
                    data = text.encode()
                    info.size = len(data)
                    tar.addfile(info, io.BytesIO(data))
            done = subprocess.run(["sh", "scripts/stock_package.sh", "notices", str(path)],
                                  cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True)
            return done.returncode, done.stderr

    def test_a_tarball_with_both_files_passes_quietly(self):
        big = GOOD + "padding line\n" * 20000  # larger than a pipe: nothing may stop reading early
        self.assertEqual(self.check([(DOC + "lakehouse-third-party-notices.txt", big),
                                     (DOC + "lakehouse-rust-library-notices.html", "<html/>" * 20000),
                                     ("usr/lib/postgresql/19/lib/anvai_lake_fdw.so", "so")]), (0, ""))

    def test_a_file_that_is_no_tarball_is_refused_and_nothing_is_left(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "package.tar.gz"
            path.write_text("not a tarball")
            done = subprocess.run(["sh", "scripts/stock_package.sh", "notices", str(path)],
                                  cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True,
                                  env={**os.environ, "TMPDIR": tmp})
            self.assertEqual(done.returncode, 1)
            self.assertTrue(done.stderr.rstrip().endswith("FAIL: the tarball cannot be listed"), done.stderr)
            self.assertEqual(os.listdir(tmp), ["package.tar.gz"])

    def test_refusals(self):
        txt, html = DOC + "lakehouse-third-party-notices.txt", DOC + "lakehouse-rust-library-notices.html"
        cases = {
            "no crate list": [(html, "h")],
            "no library file": [(txt, GOOD)],
            "two crate lists": [(txt, GOOD), ("usr/share/doc/other/extension/lakehouse-third-party-notices.txt", GOOD), (html, "h")],
            "a dot that is any character": [(DOC + "lakehouse-third-party-noticesxtxt", GOOD), (html, "h")],
            "extension is not under doc": [("usr/share/extension/lakehouse-third-party-notices.txt", GOOD), (html, "h")],
            "outside the documentation": [("usr/lib/lakehouse-third-party-notices.txt", GOOD), (html, "h")],
            "a longer name": [(txt + ".bak", GOOD), (html, "h")],
            "a prefixed name": [(DOC + "not-lakehouse-third-party-notices.txt", GOOD), (html, "h")],
            "header only": [(txt, GOOD.split("x 1")[0]), (html, "h")],
            "fewer entries than counted": [(txt, GOOD.replace("x 1\nLicence: MIT\n", "", 1)), (html, "h")],
            "more entries than counted": [(txt, GOOD + "y 1\nLicence: MIT\n"), (html, "h")],
            "count line elsewhere": [(txt, "\n" + GOOD), (html, "h")],
            "count of zero": [(txt, GOOD.replace("names the 2", "names the 0").replace("Licence: MIT\n", "")), (html, "h")],
            "empty library file": [(txt, GOOD), (html, "")],
            "count line only in the library file": [(txt, "nothing\n"), (html, GOOD)],
        }
        for name, members in cases.items():
            with self.subTest(name):
                code, err = self.check(members)
                self.assertEqual(code, 1, err)
                self.assertTrue(err.startswith("FAIL: "), err)


if __name__ == "__main__":
    unittest.main()
