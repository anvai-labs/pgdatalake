"""Pins for the memory budget harness (memory plan M0).

    python3 -m unittest discover -s scripts/perf/memory_budget -p 'test_*.py'

The first three classes need no cluster. `Harness` starts real clusters under
a real scope, so it needs an installed build and a systemd user session, and
runs only when LH_MEMORY_BUDGET_PG names the pgsql directory:

    LH_MEMORY_BUDGET_PG=build/tmp_install/usr/local/pgsql python3 -m unittest \\
        discover -s scripts/perf/memory_budget -p 'test_*.py'
"""
import itertools
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cgroup  # noqa: E402
import pss  # noqa: E402
import run  # noqa: E402

PG = os.environ.get("LH_MEMORY_BUDGET_PG")

# The live probe module needs psycopg2 and the fixture package; where they
# are absent (the quick CI job) its pin is skipped, and the fork-tests job
# runs this set again with them present.
sys.path.insert(0, str(HERE.parent))
try:
    import instance_cache_probe as probe  # noqa: E402
except ImportError:
    probe = None


class Cgroup(unittest.TestCase):
    def test_scope_limits_are_separate_arguments(self):
        scope = cgroup.Scope("pair", ["CPUQuota=400%", "MemoryMax=1024M"])
        with mock.patch.object(subprocess, "Popen") as launch:
            scope.run(["postgres"])
        self.assertEqual(launch.call_args.args[0][-5:],
                         ["-p", "CPUQuota=400%", "-p", "MemoryMax=1024M", "postgres"])

    FILES = {
        "memory.stat": "anon 7\nfile 44\nkernel 3\nshmem 37\nslab 2\nsock 1\n",
        "memory.events": "low 0\nmax 0\noom 0\noom_kill 0\n",
        "cpu.stat": "usage_usec 100\nuser_usec 60\n",
        "memory.current": "55\n",
        "memory.peak": "96\n",
    }

    def scope(self, files):
        scope = cgroup.Scope("pin")
        scope._read = lambda file: files[file]
        return scope

    def test_a_sample_carries_every_required_counter(self):
        sample = self.scope(self.FILES).sample()
        self.assertEqual((sample["memory_peak"], sample["anon"], sample["file"], sample["shmem"]), (96, 7, 44, 37))
        self.assertEqual((sample["events"]["oom_kill"], sample["cpu_usage_usec"]), (0, 100))

    def test_a_missing_counter_fails_by_name(self):
        files = {**self.FILES, "memory.stat": "anon 7\nfile 44\n"}
        with self.assertRaisesRegex(RuntimeError, "memory.stat lacks kernel, shmem, slab"):
            self.scope(files).sample()

    def test_a_malformed_counter_is_an_error(self):
        with self.assertRaises(ValueError):
            self.scope({**self.FILES, "memory.current": "not a number"}).sample()

    def test_the_summary_quotes_the_peak_and_the_end_sample(self):
        def sample(t, peak, current, anon, cpu, events):
            return dict(t=t, memory_peak=peak, memory_current=current, anon=anon, file=current - anon,
                        kernel=0, shmem=0, cpu_usage_usec=cpu, events=events)

        scope = self.scope(self.FILES)
        scope.samples = [sample(1.0, 50, 40, 1, 10, {}), sample(3.5, 96, 55, 7, 100, {"max": 1})]
        self.assertEqual(scope.summary(), {
            "samples": 2, "seconds": 2.5, "memory_peak": 96, "memory_current_end": 55,
            "anon_end": 7, "file_end": 48, "kernel_end": 0, "shmem_end": 0,
            "cpu_usec": 90, "events": {"max": 1},
        })
        self.assertEqual(self.scope(self.FILES).summary(), {})


    def test_a_failed_periodic_sample_cannot_publish_a_successful_receipt(self):
        scope = cgroup.Scope("pin")
        with mock.patch.object(scope, "sample", side_effect=[ValueError("invalid counter"), {"t": 1}]):
            stop = scope.start()
            scope.thread.join(timeout=5)
            self.assertFalse(scope.thread.is_alive())
            with self.assertRaisesRegex(RuntimeError, "periodic cgroup sample failed.*invalid counter"):
                scope.finish(stop)

    def test_the_series_ends_with_its_latest_sample(self):
        scope = cgroup.Scope("pin")
        clock = itertools.count()
        scope.sample = lambda: {"t": next(clock)}
        stop = threading.Event()

        def late_periodic_sample():
            # A periodic sample lands as stop is set, before its thread exits.
            stop.wait(5)
            scope.samples.append(scope.sample())

        scope.thread = threading.Thread(target=late_periodic_sample, daemon=True)
        scope.thread.start()
        final = scope.finish(stop)
        # Joined first, then sampled: the final reading is the latest one.
        self.assertIs(scope.samples[-1], final)
        self.assertEqual([sample["t"] for sample in scope.samples], [0, 1])


class Pss(unittest.TestCase):
    # A real smaps_rollup: a mapping header, the counters, counters without a
    # unit, and the kernel's names for the private ones.
    ROLLUP = """\
00400000-01486000 r--p 00000000 08:01 1055044                    /usr/bin/postgres
Rss:              200 kB
Pss:              100 kB
Pss_Dirty:          4 kB
Shared_Clean:     100 kB
Private_Clean:      5 kB
Private_Dirty:      4 kB
Referenced:       200 kB
Anonymous:          4 kB
THPeligible:       0
ProtectionKey:     0
"""

    def test_the_rollup_counts_clean_and_dirty_private_pages(self):
        sizes = pss.parse_rollup(self.ROLLUP)
        self.assertEqual((sizes["Private_Clean"], sizes["Private_Dirty"]), (5 * 1024, 4 * 1024))
        self.assertEqual((sizes["Pss"], sizes["Rss"]), (100 * 1024, 200 * 1024))
        self.assertEqual(set(sizes) - {"Rss", "Pss", "Pss_Dirty", "Shared_Clean", "Private_Clean",
                                       "Private_Dirty", "Referenced", "Anonymous"}, set())

    def test_a_snapshot_sums_each_role(self):
        procs = {1: (0, 100, "/usr/local/pgsql/bin/postgres -D /x"),
                 2: (1, 101, "postgres: checkpointer"),
                 3: (1, 102, "postgres: postgres vsingh [local] idle")}
        with mock.patch.object(pss, "tree", return_value=procs), mock.patch.object(
                pss, "rollup", side_effect=lambda pid: pss.parse_rollup(self.ROLLUP) if pid == 2 else {}):
            snapshot = pss.snapshot(1)
        self.assertEqual(snapshot["pss_total"], 100 * 1024)
        self.assertEqual(snapshot["roles"], {
            "postmaster": {"count": 1, "pss": 0, "private": 0, "rss": 0},
            "background": {"count": 1, "pss": 100 * 1024, "private": 9 * 1024, "rss": 200 * 1024},
            "backend": {"count": 1, "pss": 0, "private": 0, "rss": 0},
        })
        self.assertEqual([p["role"] for p in snapshot["processes"]], ["postmaster", "background", "backend"])

    def test_titles_by_role(self):
        def role(cmdline):
            return pss.role(2, 1, cmdline)

        # Every auxiliary description the fork defines (proctypelist.h) and
        # the built-in background workers it registers by name.
        # Every auxiliary description the fork defines (proctypelist.h) and
        # the built-in background workers it registers by name.
        self.assertEqual(set(pss.AUXILIARY), {
            "archiver", "autovacuum launcher", "autovacuum worker", "background worker",
            "background writer", "checkpointer", "datachecksums launcher", "datachecksums worker",
            "logical replication launcher", "slotsync worker", "startup", "syslogger",
            "walreceiver", "walsummarizer", "walwriter"})
        for name in pss.AUXILIARY:
            self.assertEqual(role(f"postgres: {name} "), "background", name)
        self.assertEqual(role("postgres: io worker 1 "), "background")
        self.assertEqual(role("postgres: logical replication launcher "), "background")
        for kind in ("apply", "parallel apply", "sequencesync", "tablesync"):
            self.assertEqual(role(f"postgres: logical replication {kind} worker for subscription 7 "), "background")
        self.assertEqual(role("postgres: logical replication tablesync worker for subscription 7 sync 3 "), "background")
        self.assertEqual(role("postgres: prod: autovacuum launcher "), "background")
        self.assertEqual(role("postgres: prod: io worker 0 "), "background")
        self.assertEqual(role("postgres: prod: db alice 10.0.0.1(5000) idle"), "backend")
        self.assertEqual(role("postgres: postgres vsingh [local] idle"), "backend")
        self.assertEqual(role("postgres: standalone backend "), "backend")
        # A client's user name comes first in its title: it may begin with an
        # auxiliary word, and its activity text may contain any of these words.
        self.assertEqual(role("postgres: walwriter_ops postgres [local] idle"), "backend")
        self.assertEqual(role("postgres: checkpointer_ops db 10.0.0.1(5) idle"), "backend")
        self.assertEqual(role("postgres: autovacuum launcher is my name db [local] idle"), "backend")
        self.assertEqual(role("postgres: db user [local] SELECT 'parallel worker'"), "backend")
        self.assertEqual(role("postgres: walsender alice db [local] idle"), "backend")
        self.assertEqual(role("/usr/local/pgsql/bin/postgres -D /data -p 5432"), "backend")
        self.assertEqual(role("postgres -D /data"), "backend")
        self.assertEqual(role("postgres: parallel worker for PID 7"), "worker")
        self.assertEqual(role("postgres: lakehouse instance cache"), "owner")
        self.assertEqual(role("postgres: lakehouse publisher"), "publisher")
        self.assertEqual(role("/usr/sbin/sshd -D"), "other")
        self.assertEqual(pss.role(1, 1, "/usr/local/pgsql/bin/postgres -D /x"), "postmaster")

    def test_active_auxiliary_titles_and_lookalike_clients(self):
        cases = {
            "prod: autovacuum worker lake": "background",
            "archiver last was 0000000100000000000000A7": "background",
            "startup recovering 0000000100000000000000A7": "background",
            "walreceiver streaming A/000000A7": "background",
            "parallel worker for PID 7": "worker",
            "parallel worker for PID 7 db [local] idle": "backend",
            "autovacuum worker db 127.0.0.1(55101) SELECT": "backend",
        }
        for title, expected in cases.items():
            with self.subTest(title=title):
                self.assertEqual(pss.role(2, 1, f"postgres: {title}"), expected)


class RunDirectory(unittest.TestCase):
    ARGV = ["run.py", "--pg", "/no/such/install", "--label", "pin", "--", "true"]

    def test_an_existing_run_directory_is_refused_before_anything_runs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "lh-memory-pin").mkdir()
            (root / "lh-memory-pin" / "marker").write_text("a live cluster's data")
            with mock.patch.object(run, "ROOT", root), mock.patch.object(sys, "argv", self.ARGV):
                with self.assertRaisesRegex(SystemExit, "refusing to reuse existing"):
                    run.main()
            self.assertEqual((root / "lh-memory-pin" / "marker").read_text(), "a live cluster's data")
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["lh-memory-pin"])

    def test_a_label_names_one_directory(self):
        self.assertEqual(run.run_dir("warm-pass_1"), run.ROOT / "lh-memory-warm-pass_1")
        for bad in ("", ".", "../x", "a/b", "a b", "x\n"):
            with self.assertRaisesRegex(SystemExit, "bad label"):
                run.run_dir(bad)


class StartupSettings(unittest.TestCase):
    def test_renamed_limits_must_be_registered_by_the_preloaded_build(self):
        for name in ("lakehouse.memory_total_kb", "lakehouse.instance_cache_memory_kb",
                     "lakehouse.memory_total", "lakehouse.instance_cache_memory"):
            sql = mock.Mock()
            sql.return_value = subprocess.CompletedProcess([], 0, stdout=name + "\n")
            run.check_settings(sql, [name + "=16MB"])
            self.assertIn("pg_catalog.pg_settings", sql.call_args.args[0])
            sql.return_value = subprocess.CompletedProcess([], 0, stdout="")
            with self.assertRaisesRegex(RuntimeError, "unregistered"):
                run.check_settings(sql, [name + "=16MB"])


class HarnessFaults(unittest.TestCase):
    """Teardown follows ownership, with or without a real cluster."""

    def test_the_cluster_ignores_inherited_libpq_address_and_service(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            output = root / "receipt.json"
            scope = mock.Mock(samples=[])
            scope.run.side_effect = RuntimeError("stop before launching")
            pg_config = subprocess.CompletedProcess([], 0, stdout="/lib/x\n", stderr="")
            argv = ["run.py", "--pg", str(root / "pgsql"), "--label", "pin", f"--output={output}", "--", "true"]
            with mock.patch.object(run, "ROOT", root), mock.patch.object(run, "Scope", return_value=scope), \
                    mock.patch.object(run, "initdb"), mock.patch.object(run.subprocess, "run", return_value=pg_config), \
                    mock.patch.dict(os.environ, {"PGHOSTADDR": "127.0.0.2", "PGSERVICE": "my-other-cluster"}), \
                    mock.patch.object(sys, "argv", argv), self.assertRaisesRegex(SystemExit, "2"):
                run.main()
            env = scope.run.call_args.kwargs["env"]
            self.assertEqual(env["PGHOST"], str(root / "lh-memory-pin"))
            self.assertNotIn("PGHOSTADDR", env)
            self.assertNotIn("PGSERVICE", env)

    def test_a_lost_directory_claim_never_touches_the_winner(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            home = root / "lh-memory-pin"
            output = root / "receipt.json"
            calls = []
            mkdir = pathlib.Path.mkdir

            def competing_mkdir(path, *args, **kwargs):
                # Another run wins the label between the check and the claim.
                if path == home:
                    mkdir(path, parents=True, exist_ok=True)
                    (home / "data").mkdir()
                    (home / "data" / "postmaster.pid").write_text("4242\n")
                return mkdir(path, *args, **kwargs)

            def recorded_run(argv, *args, **kwargs):
                calls.append([str(part) for part in argv])
                return subprocess.CompletedProcess(argv, 0, stdout="/lib/x\n", stderr="")

            argv = ["run.py", "--pg", str(root / "pgsql"), "--label", "pin", f"--output={output}", "--", "true"]
            with mock.patch.object(run, "ROOT", root), mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(pathlib.Path, "mkdir", competing_mkdir), \
                    mock.patch.object(run.subprocess, "run", recorded_run):
                with self.assertRaises(SystemExit) as raised:
                    run.main()
            self.assertEqual(raised.exception.code, 2)
            receipt = json.loads(output.read_text())
            self.assertIn("another run holds", receipt["harness_error"])
            self.assertNotIn("stopped", receipt)
            self.assertEqual((home / "data" / "postmaster.pid").read_text(), "4242\n")
            self.assertEqual(calls, [[str((root / "pgsql").resolve() / "bin" / "pg_config"), "--libdir"]])

    def test_a_failed_initdb_keeps_its_words_and_cleans_its_own_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            pgbin = root / "pgsql" / "bin"
            pgbin.mkdir(parents=True)
            (pgbin / "pg_config").write_text("#!/bin/sh\necho /lib/x\n")
            (pgbin / "initdb").write_text("#!/bin/sh\necho 'initdb: could not create directory' >&2\nexit 1\n")
            for script in pgbin.iterdir():
                script.chmod(0o755)
            output = root / "receipt.json"
            argv = ["run.py", "--pg", str(root / "pgsql"), "--label", "pin", f"--output={output}", "--", "true"]
            with mock.patch.object(run, "ROOT", root), mock.patch.object(sys, "argv", argv):
                with self.assertRaises(SystemExit) as raised:
                    run.main()
            self.assertEqual(raised.exception.code, 2)
            receipt = json.loads(output.read_text())
            self.assertIn("initdb exited with 1: initdb: could not create directory", receipt["harness_error"])
            self.assertTrue(receipt["stopped"])
            self.assertFalse((root / "lh-memory-pin").exists())

    def test_the_port_can_be_overridden_on_a_shared_machine(self):
        with mock.patch.dict(os.environ, {"LH_MEMORY_BUDGET_PORT": "60000"}):
            self.assertEqual(run.port(), 60000)
        environment = {key: value for key, value in os.environ.items() if key != "LH_MEMORY_BUDGET_PORT"}
        with mock.patch.dict(os.environ, environment, clear=True):
            self.assertEqual(run.port(), run.DEFAULT_PORT)
        for bad in ("80", "70000", "abc"):
            with mock.patch.dict(os.environ, {"LH_MEMORY_BUDGET_PORT": bad}), self.assertRaises(ValueError):
                run.port()


@unittest.skipUnless(probe, "the instance cache probe needs psycopg2 and the fixtures")
class ProbePaths(unittest.TestCase):
    """The probe's two-session control, with the fork's documents and with
    the stock kit's missing function, without a cluster."""

    def test_the_two_session_control_compares_documents_on_the_fork(self):
        steps, documents = [], {}

        def runner(cursor, step):
            steps.append(step)

        def memory(cursor):
            return documents.pop(cursor)

        documents = {
            "fresh": {"block_cache": {"released_bytes": 4437}, "metadata_store": {"charged": 4437, "copied_bytes": 0}},
            "mine": {"block_cache": {"released_bytes": 35496}, "metadata_store": {"charged": 4437, "copied_bytes": 31059}},
        }
        with mock.patch.object(probe.psycopg2, "connect") as connect, \
                mock.patch.object(probe, "configure") as configure:
            connect.return_value.cursor.return_value.__enter__.return_value = "fresh"
            # The long session's cursor is the test's own stand-in.
            self.assertEqual(probe.memory_control("db", "mine", runner, memory), "fork")
            self.assertEqual(steps, ["fresh_session_first_scan", "long_session_after"])
            connect.return_value.close.assert_called_once()
            configure.assert_called_once()

    def test_a_document_that_leaks_the_other_session_fails(self):
        def runner(cursor, step):
            pass

        same = {"block_cache": {"released_bytes": 1}, "metadata_store": {"charged": 1, "copied_bytes": 5}}
        with mock.patch.object(probe.psycopg2, "connect") as connect, \
                mock.patch.object(probe, "configure"):
            connect.return_value.cursor.return_value.__enter__.return_value = "fresh"
            with self.assertRaises(AssertionError):
                probe.memory_control("db", "mine", runner, lambda cursor: dict(same))

    def test_the_stock_kit_without_the_function_is_skipped(self):
        steps = []

        def runner(cursor, step):
            steps.append(step)

        with mock.patch.object(probe.psycopg2, "connect") as connect, \
                mock.patch.object(probe, "configure"):
            connect.return_value.cursor.return_value.__enter__.return_value = "fresh"
            self.assertIsNone(probe.memory_control("db", "mine", runner, lambda cursor: None))
            self.assertEqual(steps, ["fresh_session_first_scan", "long_session_after"])
            connect.return_value.close.assert_called_once()


@unittest.skipUnless(PG, "set LH_MEMORY_BUDGET_PG to an installed pgsql directory")
class Harness(unittest.TestCase):
    """Real clusters under a real scope: the paths a receipt depends on."""

    def harness(self, label, command, *flags):
        # A label names one run directory; two concurrent pin runs must not
        # collide on a shared machine.
        label = f"{label}-{os.getpid()}"
        return subprocess.run(
            [sys.executable, str(HERE / "run.py"), "--pg", PG, "--label", label, *flags, "--", *command],
            capture_output=True, text=True)

    def test_a_failed_workload_keeps_its_exit_code_and_leaves_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = pathlib.Path(tmp) / "receipt.json"
            result = self.harness("pin-fail", ["python3", "-c", "import sys; sys.stderr.write('why\\n'); sys.exit(7)"],
                                  f"--output={output}")
            receipt = json.loads(output.read_text())
            # The complete streams stay beside the receipt, failures included.
            self.assertEqual(output.with_suffix(".stderr").read_text(), "why\n")
            self.assertEqual(receipt["workload_rc"], 7)
            self.assertEqual(receipt["workload_stderr_tail"], "why\n")
            self.assertTrue(receipt["stopped"])
            self.assertNotIn("harness_error", receipt)
        self.assertEqual(result.returncode, 7, result.stderr)
        self.assertEqual(json.loads(result.stdout)["workload_rc"], 7)
        self.assertFalse((run.ROOT / f"lh-memory-pin-fail-{os.getpid()}").exists())

    def test_a_server_that_cannot_start_is_a_harness_error_and_leaves_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = pathlib.Path(tmp) / "receipt.json"
            result = self.harness("pin-option", ["true"], f"--output={output}", "--set", "shared_buffers=not-a-size")
            # The receipt is written on this path too, and names the failure.
            receipt = json.loads(output.read_text())
            self.assertIn("harness_error", receipt)
            self.assertTrue(receipt["stopped"])
            self.assertFalse(output.with_suffix(".stdout").exists())
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("harness_error", json.loads(result.stderr))
        self.assertFalse((run.ROOT / f"lh-memory-pin-option-{os.getpid()}").exists())

    @unittest.skipIf(os.geteuid() == 0, "requires ordinary directory permissions")
    def test_failed_removal_fails_the_launch_and_keeps_the_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = pathlib.Path(tmp) / "receipt.json"
            workload = """
import os
from pathlib import Path
child = Path(os.environ["PGHOST"]) / "fixture"
child.mkdir()
(child / "marker").touch()
child.chmod(0o500)
"""
            with mock.patch.dict(os.environ, HOME=tmp):
                result = self.harness("pin-cleanup", [sys.executable, "-c", workload], f"--output={output}")
            receipt = json.loads(output.read_text())
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertEqual(receipt["workload_rc"], 0)
            self.assertTrue(receipt["stopped"])
            self.assertIn("remove", receipt["harness_error"])

    def test_a_second_run_with_the_same_label_leaves_the_live_cluster_alone(self):
        home = run.ROOT / f"lh-memory-pin-live-{os.getpid()}"
        # initdb also writes a transient postmaster.pid. Wait for the actual
        # workload and hold it until end() closes the pipe via communicate().
        ready = home / "workload-ready"
        workload = "import pathlib, sys; pathlib.Path(sys.argv[1]).touch(); sys.stdin.read()"
        first = subprocess.Popen(
            [sys.executable, str(HERE / "run.py"), "--pg", PG, "--label", f"pin-live-{os.getpid()}", "--",
             sys.executable, "-c", workload, str(ready)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        ended = []

        def end():
            if not ended:
                ended.append(first.communicate(timeout=120))
            return ended[0]

        try:
            deadline = time.time() + 60
            while time.time() < deadline and not ready.exists():
                if first.poll() is not None:
                    self.fail("the first run ended before its server started: " + end()[1].strip())
                time.sleep(0.2)
            self.assertTrue(ready.exists(), "the first workload never started")
            before = sorted(p.name for p in (home / "data").iterdir())
            second = self.harness("pin-live", ["true"])
            self.assertEqual(second.returncode, 1)
            self.assertIn("refusing to reuse existing", second.stderr)
            self.assertEqual(sorted(p.name for p in (home / "data").iterdir()), before)
        finally:
            err = end()[1]
        self.assertEqual(first.returncode, 0, err)
        self.assertFalse(home.exists())


if __name__ == "__main__":
    unittest.main()
