#!/usr/bin/env python3
"""scripts/stock_package.sh checks required arguments and reads pg-images strictly.

The package workflow builds and verifies the majors the script prints. A
line the script skipped would drop a major from both sets of jobs with every
check green, so every malformed file is refused. Every case runs under each
of sh, dash and bash that is installed: the script must not depend on a
shell that carries "set -e" into command substitutions (bash does not,
outside POSIX mode). No Docker is needed.

The cases about lakehouse_managed (the second extension of the PostgreSQL 19
package) run collect and verify against a stand-in for the docker command
that this file writes. It answers each psql call from a list, so the cases
show which answers the script refuses and in which database it asks; they
do not show that a real package gives the answers the script accepts. That
is the package workflow's part.
"""
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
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


# The stand-in for docker. It reads the file FAKE_DOCKER names: the major the
# build stage reports, the directory "docker cp" copies out of that stage, the
# date the unpacked files carry, and the answers to psql as [database, text
# the statement contains, output, status], of which the first that fits is
# given. A statement without an answer fails. Every psql call is appended to
# the log as "database<TAB>statement in one line", and every copy out of the
# build stage as "cp<TAB>the directory copied to".
FAKE_DOCKER = r"""#!%s -B
import json, os, shutil, sys
with open(os.environ["FAKE_DOCKER"]) as f:
    conf = json.load(f)
args = sys.argv[1:]
if args[0] == "run":
    if "-d" in args:
        print("fake")
    elif "PG_MAJOR" in args[-1]:
        print(conf["major"])
    else:
        print("debian13")
elif args[0] == "create":
    print("fake")
elif args[0] == "inspect":
    print("amd64")
elif args[0] == "cp" and args[-2].startswith("fake:/out"):
    shutil.copytree(conf["stage"], args[-1], dirs_exist_ok=True)
    with open(conf["log"], "a") as log:
        log.write("cp\t" + args[-1] + "\n")
elif args[0] == "exec":
    rest = args[2:]
    if rest[0] == "stat":
        print("755")
    elif rest[0] == "sort":
        print(conf["mtime"])
    elif rest[0] == "psql":
        db = rest[rest.index("-d") + 1] if "-d" in rest else "postgres"
        with open(conf["log"], "a") as log:
            log.write(db + "\t" + " ".join(rest[-1].split()) + "\n")
        for want_db, text, out, status in conf["sql"]:
            if want_db == db and text in rest[-1]:
                if out:
                    print(out)
                sys.exit(status)
        sys.stderr.write("fake docker: no answer in %%s for: %%s\n" %% (db, rest[-1]))
        sys.exit(1)
""" % sys.executable

MTIME = 1700000000
CHECK_DB = "lakehouse_managed_check"
# not the version of any release: the script must read it from the tarball
MANAGED_VERSION = "0.99"
READER_FILES = {
    "lib/anvai_lake_fdw.so": "",
    "extension/lakehouse.control": "default_version = '0.1-fdw'\n",
    "extension/lakehouse--0.1-fdw.sql": "",
}
MANAGED_CONTROL = "extension/lakehouse_managed.control"
MANAGED_SCRIPT = "extension/lakehouse_managed--%s.sql" % MANAGED_VERSION
MANAGED_FILES = {
    MANAGED_CONTROL: "comment = 'x'\ndefault_version = '%s'\nrequires = 'lakehouse'\n" % MANAGED_VERSION,
    MANAGED_SCRIPT: "",
}
READER_SQL = [
    ["postgres", "CREATE EXTENSION lakehouse;", "0.1-fdw", 0],
    ["postgres", "lakehouse.version()", "x", 0],
    ["postgres", "pg_available_extensions", "0", 0],
]
MANAGED_SQL = [
    ["postgres", "FROM pg_am", "0", 0],
    ["postgres", "FROM pg_event_trigger", "0", 0],
    ["postgres", "CREATE DATABASE " + CHECK_DB, "", 0],
    [CHECK_DB, "CREATE EXTENSION lakehouse_managed CASCADE", MANAGED_VERSION, 0],
    [CHECK_DB, "extname = 'lakehouse'", "0.1-fdw", 0],
    [CHECK_DB, "FROM pg_am", "1", 0],
    [CHECK_DB, "FROM pg_event_trigger", "2", 0],
]


# files of lakehouse_managed that are neither its control file nor a script
OTHER_FILE = "lib/lakehouse_managed.so"
IN_DIRECTORY = "extension/lakehouse_managed/notes.txt"
EMPTY_DIRECTORY = "extension/lakehouse_managed/"


def files_of(major):
    files = dict(READER_FILES)
    if major == "19":
        files.update(MANAGED_FILES)
    return files


class ManagedExtension(unittest.TestCase):
    """collect and verify: lakehouse_managed is in the package for 19 and in no other."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = self.tmp.name
        os.mkdir(os.path.join(self.dir, "bin"))
        docker = os.path.join(self.dir, "bin", "docker")
        with open(docker, "w") as f:
            f.write(FAKE_DOCKER)
        os.chmod(docker, 0o755)
        self.count = 0

    def script(self, shell, major, files, sql, *args, collect_major=None, tmpdir=None):
        """Run the script with the stand-in; returns the result and the psql log.

        A name in files that ends in "/" is an empty directory of the stage.
        tmpdir, when given, is the directory the script makes its own
        temporary directories in.
        """
        self.count += 1
        stage = os.path.join(self.dir, "stage%d" % self.count)
        for name, text in files.items():
            path = os.path.join(stage, "usr", name)
            if name.endswith("/"):
                os.makedirs(path)
                continue
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as f:
                f.write(text)
        log = os.path.join(self.dir, "log%d" % self.count)
        open(log, "w").close()
        conf = os.path.join(self.dir, "conf%d" % self.count)
        with open(conf, "w") as f:
            json.dump({"major": major, "stage": stage, "mtime": MTIME, "log": log,
                       "sql": sql + [["postgres", "server_version_num", major + "0000", 0]]}, f)
        env = dict(os.environ, FAKE_DOCKER=conf,
                   PATH=os.path.join(self.dir, "bin") + os.pathsep + os.environ["PATH"])
        env.pop("STOCK_PG_IMAGES", None)
        env.pop("STOCK_PG_MAJOR", None)
        if collect_major:
            env["STOCK_PG_MAJOR"] = collect_major
        if tmpdir:
            env["TMPDIR"] = tmpdir
        r = subprocess.run([shell, "scripts/stock_package.sh", *args], cwd=ROOT, env=env,
                           capture_output=True, text=True)
        with open(log) as f:
            return r, [tuple(l.rstrip("\n").split("\t", 1)) for l in f]

    def verify(self, shell, major, files, sql):
        self.count += 1
        out = os.path.join(self.dir, "dist%d" % self.count)
        os.mkdir(out)
        name = "anvai-lake-fdw-t-pg%s-debian13-amd64.tar.gz" % major
        with tarfile.open(os.path.join(out, name), "w:gz") as t:
            for member, text in sorted(files.items()):
                info = tarfile.TarInfo("usr/" + member)
                info.size, info.mtime = len(text), MTIME
                t.addfile(info, io.BytesIO(text.encode()))
        with open(os.path.join(out, name), "rb") as f:
            digest = hashlib.sha256(f.read()).hexdigest()
        with open(os.path.join(out, "SHA256SUMS"), "w") as f:
            f.write("%s  %s\n" % (digest, name))
        return self.script(shell, major, files, sql, "verify", out)

    def refused(self, r, *texts):
        self.assertNotEqual(r.returncode, 0, r.stdout)
        self.assertEqual(r.stdout, "")
        for text in ("FAIL: ",) + texts:
            self.assertIn(text, r.stderr)

    def test_verify_19_creates_both_extensions(self):
        for shell in SHELLS:
            with self.subTest(shell=shell):
                r, log = self.verify(shell, "19", files_of("19"), READER_SQL + MANAGED_SQL)
                self.assertEqual(r.returncode, 0, r.stderr)
                self.assertIn("lakehouse_managed %s" % MANAGED_VERSION, r.stdout)
                self.assertTrue(r.stdout.endswith(" OK\n"), r.stdout)
                # the reader alone in the first database, and it is asked
                # before the second database exists
                first = [s for db, s in log if db == "postgres"]
                self.assertFalse([s for s in first if "lakehouse_managed" in s and "CREATE EXTENSION" in s])
                order = [i for i, s in enumerate(first)
                         if "FROM pg_am" in s or "FROM pg_event_trigger" in s or "CREATE DATABASE" in s]
                self.assertEqual(len(order), 3)
                self.assertIn("CREATE DATABASE", first[order[2]])
                second = [s for db, s in log if db == CHECK_DB]
                self.assertIn("CREATE EXTENSION lakehouse_managed CASCADE", second[0])
                self.assertFalse([s for s in second if "CREATE EXTENSION lakehouse;" in s])
                self.assertEqual(len(second), 4)
                # what is asked, since the stand-in answers whatever the rest
                # of a statement says
                self.assertIn("amname = 'lakehouse'", first[order[0]])
                self.assertTrue(first[order[1]].endswith("FROM pg_event_trigger"), first[order[1]])
                for statement, texts in (
                        (second[2], ("FROM pg_am o", "o.amname = 'lakehouse'", "o.amtype = 't'",
                                     "d.classid = 'pg_am'::regclass")),
                        (second[3], ("FROM pg_event_trigger o", "o.evtevent = 'sql_drop'",
                                     "d.classid = 'pg_event_trigger'::regclass"))):
                    for text in texts + ("d.objid = o.oid", "d.deptype = 'e'",
                                         "d.refclassid = 'pg_extension'::regclass", "e.oid = d.refobjid",
                                         "e.extname = 'lakehouse_managed'"):
                        self.assertIn(text, statement)

    def test_verify_19_refuses(self):
        def answer(db, text, out, status=0):
            return [[db, text, out, status]] + READER_SQL + MANAGED_SQL

        def without(name):
            return {k: v for k, v in files_of("19").items() if k != name}

        good = READER_SQL + MANAGED_SQL
        cases = {
            "no control file": (without(MANAGED_CONTROL), good, "lakehouse_managed.control"),
            "two control files": (dict(files_of("19"), **{"other/lakehouse_managed.control": ""}), good,
                                  "lakehouse_managed.control"),
            "no script": (without(MANAGED_SCRIPT), good, "lakehouse_managed--"),
            "control file without a version": (
                dict(files_of("19"), **{MANAGED_CONTROL: "requires = 'lakehouse'\n"}), good, "default_version"),
            "access method with the reader alone": (
                files_of("19"), answer("postgres", "FROM pg_am", "1"), "access method", "reader alone"),
            "event trigger with the reader alone": (
                files_of("19"), answer("postgres", "FROM pg_event_trigger", "1"), "event trigger", "reader alone"),
            "the reader's question fails": (
                files_of("19"), answer("postgres", "FROM pg_am", "", 1), "access method"),
            "no second database": (
                files_of("19"), answer("postgres", "CREATE DATABASE", "", 1), "database"),
            "lakehouse_managed cannot be created": (
                files_of("19"), answer(CHECK_DB, "CREATE EXTENSION lakehouse_managed", "", 1), "cannot be created"),
            "another version": (
                files_of("19"), answer(CHECK_DB, "CREATE EXTENSION lakehouse_managed", "0.15"),
                "'0.15'", MANAGED_VERSION),
            "no reader after the cascade": (
                files_of("19"), answer(CHECK_DB, "extname = 'lakehouse'", ""), "CASCADE"),
            "no access method": (
                files_of("19"), answer(CHECK_DB, "FROM pg_am", "0"), "access method"),
            "no event trigger": (
                files_of("19"), answer(CHECK_DB, "FROM pg_event_trigger", "0"), "event trigger"),
            "the event trigger question fails": (
                files_of("19"), answer(CHECK_DB, "FROM pg_event_trigger", "", 1), "event trigger"),
        }
        for name, (files, sql, *texts) in cases.items():
            for shell in SHELLS:
                with self.subTest(case=name, shell=shell):
                    r, _ = self.verify(shell, "19", files, sql)
                    self.refused(r, *texts)

    def test_verify_17_and_18_have_the_reader_alone(self):
        for major in ("17", "18"):
            for shell in SHELLS:
                with self.subTest(major=major, shell=shell):
                    r, log = self.verify(shell, major, files_of(major), READER_SQL)
                    self.assertEqual(r.returncode, 0, r.stderr)
                    self.assertIn("no lakehouse_managed", r.stdout)
                    self.assertTrue([s for db, s in log if "pg_available_extensions" in s
                                     and "lakehouse_managed" in s and db == "postgres"])
                    self.assertFalse([s for db, s in log if db != "postgres" or "CREATE DATABASE" in s])

    def test_verify_17_and_18_refuse(self):
        for major in ("17", "18"):
            cases = (
                ("control file", dict(files_of(major), **{MANAGED_CONTROL: ""}), READER_SQL),
                ("script", dict(files_of(major), **{MANAGED_SCRIPT: ""}), READER_SQL),
                ("another file", dict(files_of(major), **{OTHER_FILE: ""}), READER_SQL),
                ("a directory", dict(files_of(major), **{IN_DIRECTORY: ""}), READER_SQL),
                ("available", files_of(major), [["postgres", "pg_available_extensions", "1", 0]] + READER_SQL),
                ("the question fails", files_of(major),
                 [["postgres", "pg_available_extensions", "", 1]] + READER_SQL),
            )
            for name, files, sql in cases:
                for shell in SHELLS:
                    with self.subTest(major=major, case=name, shell=shell):
                        r, _ = self.verify(shell, major, files, sql)
                        self.refused(r, "lakehouse_managed", "PostgreSQL %s" % major)

    def collect(self, shell, major, files, tmpdir=None):
        self.count += 1
        out = os.path.join(self.dir, "out%d" % self.count)
        r, _ = self.script(shell, major, files, [], "collect", out, "t", collect_major=major,
                           tmpdir=tmpdir)
        return r

    def test_collect_checks_the_build_stage(self):
        # A stage that passes goes on to the tarball, which collect then
        # refuses for the notices these stages do not have: that later
        # refusal shows the stage was accepted.
        for major in MAJORS:
            for shell in SHELLS:
                with self.subTest(major=major, shell=shell):
                    r = self.collect(shell, major, files_of(major))
                    self.refused(r, "notices")
                    self.assertNotIn("lakehouse_managed", r.stderr)
        for shell in SHELLS:
            with self.subTest(shell=shell, case="two control files"):
                r = self.collect(shell, "19", dict(files_of("19"), **{"other/lakehouse_managed.control": ""}))
                self.refused(r, "build stage", "exactly one lakehouse_managed.control")
                self.assertNotIn("notices", r.stderr)
            for major in ("17", "18"):
                for name in (OTHER_FILE, IN_DIRECTORY):
                    with self.subTest(shell=shell, major=major, extra=name):
                        r = self.collect(shell, major, dict(files_of(major), **{name: ""}))
                        self.refused(r, "build stage", "lakehouse_managed", "PostgreSQL %s" % major)
                        self.assertNotIn("notices", r.stderr)
            for name in (MANAGED_CONTROL, MANAGED_SCRIPT):
                with self.subTest(shell=shell, missing=name):
                    r = self.collect(shell, "19", {k: v for k, v in files_of("19").items() if k != name})
                    self.refused(r, "build stage", "lakehouse_managed")
                    self.assertNotIn("notices", r.stderr)
                for major in ("17", "18"):
                    with self.subTest(shell=shell, major=major, extra=name):
                        r = self.collect(shell, major, dict(files_of(major), **{name: ""}))
                        self.refused(r, "build stage", "lakehouse_managed", "PostgreSQL %s" % major)
                        self.assertNotIn("notices", r.stderr)

    def test_collect_judges_the_stage_by_its_own_paths(self):
        # The directory the script keeps its temporary files in is no part
        # of the stage: its name must not count as a file of the extension.
        tmpdir = os.path.join(self.dir, "lakehouse_managed_tmp")
        os.mkdir(tmpdir)
        for major in MAJORS:
            for shell in SHELLS:
                with self.subTest(major=major, shell=shell):
                    self.count += 1
                    out = os.path.join(self.dir, "out%d" % self.count)
                    r, log = self.script(shell, major, files_of(major), [], "collect", out, "t",
                                         collect_major=major, tmpdir=tmpdir)
                    self.refused(r, "notices")
                    self.assertNotIn("lakehouse_managed", r.stderr)
                    # the stage was copied to a directory under that name
                    copies = [where for what, where in log if what == "cp"]
                    self.assertEqual(len(copies), 1)
                    self.assertTrue(copies[0].startswith(tmpdir + os.sep), copies[0])

    def test_collect_sees_an_empty_directory(self):
        for shell in SHELLS:
            for major in ("17", "18"):
                with self.subTest(shell=shell, major=major):
                    r = self.collect(shell, major, dict(files_of(major), **{EMPTY_DIRECTORY: ""}))
                    self.refused(r, "build stage", "lakehouse_managed", "PostgreSQL %s" % major)
                    self.assertNotIn("notices", r.stderr)
            # on 19 a directory is neither the control file nor a script,
            # whatever its name: the stage is judged as verify judges the
            # tarball, whose listing ends a directory in "/"
            for extra in (EMPTY_DIRECTORY, "other/lakehouse_managed.control/",
                          "other/lakehouse_managed.control/notes.txt",
                          "other/lakehouse_managed--%s.sql/" % MANAGED_VERSION):
                with self.subTest(shell=shell, major="19", extra=extra):
                    r = self.collect(shell, "19", dict(files_of("19"), **{extra: ""}))
                    self.refused(r, "notices")
                    self.assertNotIn("lakehouse_managed", r.stderr)
            for name, text in ((MANAGED_CONTROL, "exactly one lakehouse_managed.control"),
                               (MANAGED_SCRIPT, "no lakehouse_managed--*.sql")):
                for inside in ("/", "/notes.txt"):
                    with self.subTest(shell=shell, major="19", directory_for=name + inside):
                        files = {k: v for k, v in files_of("19").items() if k != name}
                        files[name + inside] = ""
                        r = self.collect(shell, "19", files)
                        self.refused(r, "build stage", text)
                        self.assertNotIn("notices", r.stderr)


if __name__ == "__main__":
    unittest.main()
