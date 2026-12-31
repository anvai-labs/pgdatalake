"""Exercise the actual helper pool on a private PostgreSQL server."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from importlib import import_module
from io import StringIO
import json
from pathlib import Path
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Timer
from uuid import UUID

import psycopg2

probe = import_module("scan-helper-admission")
analyze = import_module("managed-analyze-check")


# Mirror HOST_SIGNALS in the Rust scan helper startup tests. PostgreSQL
# installs a floating-point exception handler even in a private server.
HOST_SIGNALS = (signal.SIGHUP, signal.SIGINT, signal.SIGQUIT, signal.SIGTERM,
                signal.SIGALRM, signal.SIGUSR1, signal.SIGUSR2, signal.SIGCHLD,
                signal.SIGPIPE, signal.SIGFPE)


def tasks(pid):
    out = {}
    for path in Path(f"/proc/{pid}/task").iterdir():
        try:
            values = dict(line.split(":", 1) for line in (path / "status").read_text().splitlines())
        except FileNotFoundError:
            continue
        out[int(path.name)] = (values["Name"].strip(), int(values["SigBlk"], 16))
    return out


class Objects(dict):
    """Let the test release a blocked range only after SQL cancellation."""
    def __init__(self, source):
        super().__init__(source)
        self.hold = False
        self.waiting = Event()
        self.done = Event()

    def __getitem__(self, key):
        if self.hold and key.endswith(".parquet"):
            self.waiting.set()
            self.done.wait(30)
            return None
        return super().__getitem__(key)


def check_tids(cur, route, verify):
    """Two files with physical gaps on both sides of a TID block."""
    from embedded_reader_fixture import materialize

    keep = [{12, 1026, 2047, 2048, 2050}, {4, 1029, 2047, 2048, 2049}]
    size = 2051
    fields = [analyze.FIELDS[0], dict(analyze.FIELDS[1], required=False)]
    vector = {
        "table": {"table_uuid": "12d81351-dcd3-4306-b360-d67581816c02",
                  "snapshot_id": "501", "schema_id": 0, "ref": "main",
                  "format_version": 2, "partition_spec": []},
        "schema": fields,
        "data_files": [{"id": f"part-{f}.parquet", "physical_fields": fields,
                        "data_sequence_number": 1, "row_group_size": 1024,
                        "rows": [(f * size + i, None if i == 2048 else f"label-{f * size + i}")
                                 for i in range(size)]}
                       for f in range(len(keep))],
        "position_deletes": [{"data_file": f"part-{f}.parquet", "data_sequence_number": 2,
                              "positions": set(range(size)) - positions}
                             for f, positions in enumerate(keep)],
        "equality_deletes": [],
    }
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        pointer = materialize(vector, folder, "s3://warehouse/probe")
        # The generic fixture adds a historical schema. A managed cut has one.
        meta = json.loads(pointer.read_text())
        meta["schemas"] = meta["schemas"][-1:]
        pointer.write_text(json.dumps(meta))
        objects = {f"/warehouse/probe/{p.relative_to(folder)}": p.read_bytes()
                   for p in folder.rglob("*") if p.is_file()}
    with analyze.origins(objects, route, f"s3://warehouse/probe/metadata/{pointer.name}") as (url, calls):
        port = int(url.split(":")[-1])
        cur.execute("CREATE TEMP TABLE probe_slot_row(score bigint, label text, score_text text)")
        probe.expect(cur, 10, f"SELECT probe_slots({port}, 9, 'probe_slot_row')")
        assert calls.count(("GET", route)) == 1, calls

        # The first two live scores are 12 and 1026. COPY uses the same
        # PostgreSQL type input function as the backend fallback.
        for width, copied in ((1, 0), (3, 1)):
            cur.execute(f"CREATE TEMP TABLE probe_bad_{width}("
                        f"score bigint, label text, score_text varchar({width}))")
            cur.execute("SAVEPOINT reference_input")
            try:
                cur.copy_expert(f"COPY probe_bad_{width}(score_text) FROM STDIN",
                                StringIO("12\n1026\n"))
                raise AssertionError("expected COPY input error")
            except psycopg2.errors.StringDataRightTruncation as exc:
                expected = (exc.pgcode, exc.diag.message_primary)
                assert f"line {copied + 1}," in exc.diag.context, exc
            cur.execute("ROLLBACK TO SAVEPOINT reference_input")
            cur.execute("RELEASE SAVEPOINT reference_input")

            before = calls.count(("GET", route))
            cur.execute("SAVEPOINT helper_input")
            try:
                cur.execute(f"SELECT probe_slots({port}, 9, 'probe_bad_{width}')")
                raise AssertionError("expected helper input error")
            except psycopg2.errors.StringDataRightTruncation as exc:
                assert (exc.pgcode, exc.diag.message_primary) == expected, exc
                assert f"fixture input after {copied} heap copies" in exc.diag.context, exc
            cur.execute("ROLLBACK TO SAVEPOINT helper_input")
            cur.execute("RELEASE SAVEPOINT helper_input")
            verify(0)
            assert calls.count(("GET", route)) == before + 1, calls
            probe.expect(cur, 10, f"SELECT probe_slots({port}, 9, 'probe_slot_row')")
            verify(0)
            assert calls.count(("GET", route)) == before + 2, calls
    print("early and late input errors matched COPY, drained and allowed an explicit retry")
    print("ten copied heap slots matched serial TIDs, table OID, nullable label and fallback score")


def check(bindir, module, *, production):
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        analyze.materialize(folder, "s3://warehouse/probe",
                            UUID("12d81351-dcd3-4306-b360-d67581816c02"), files=6, rows_per_file=512)
        objects = {"/warehouse/probe/" + p.name: p.read_bytes() for p in folder.iterdir()}
    # The managed proof requires a manifest list beneath metadata/.
    metadata = json.loads(objects["/warehouse/probe/metadata.json"])
    metadata["snapshots"][0]["manifest-list"] = "s3://warehouse/probe/metadata/snap.avro"
    objects["/warehouse/probe/metadata/snap.avro"] = objects.pop("/warehouse/probe/snap.avro")
    objects["/warehouse/probe/metadata.json"] = json.dumps(metadata).encode()
    objects = Objects(objects)
    route = "/v1/enrolled/namespaces/probe/tables/events"
    with analyze.origins(objects, route, "s3://warehouse/probe/metadata.json") as (url, calls), \
            probe.cluster(bindir, module) as (params, hold, log), \
            closing(psycopg2.connect(**params)) as conn, conn.cursor() as cur:
        port = int(url.split(":")[-1])

        def pool(mode):
            return f"SELECT probe_pool({port}, {mode})"

        pid = conn.get_backend_pid()
        try:
            cur.execute("CREATE FUNCTION probe_pool(int,int) RETURNS bigint AS %s, 'probe_pool' "
                        "LANGUAGE C STRICT PARALLEL UNSAFE", (str(module),))
            cur.execute("SET lakehouse.scan_helpers = 2")
            initial = tasks(pid)
            assert list(initial) == [pid], initial
            conn.commit()

            def verify(n):
                probe.wait_until(lambda: len(tasks(pid)) == n + 1)
                active = tasks(pid)
                assert active.pop(pid) == initial[pid], active
                assert len(active) == n, active
                for _, mask in active.values():
                    for sig in HOST_SIGNALS:
                        assert mask & (1 << (sig - 1)), (mask, sig)
                return set(active)

            def copy_after_join():
                verify(0)
                cur.execute("COPY (SELECT 1) TO PROGRAM 'cat >/dev/null'")
                assert cur.rowcount == 1
                verify(0)

            if production:
                try:
                    cur.execute(pool(0))
                    raise AssertionError("production started a test-only pool")
                except psycopg2.errors.InternalError_ as exc:
                    assert exc.diag.message_primary == "fixture begin: scan helper admission refused", exc
                conn.rollback()
                verify(0)
                assert not any(path.endswith(".parquet") for _, path in calls), calls
                print("production refused the cut before file access")
                return

            probe.expect(cur, 3072, pool(0))
            copy_after_join()
            cur.execute(f"COPY ({pool(0)}) TO PROGRAM 'grep -qx 3072'")
            assert cur.rowcount == 1
            verify(0)
            print("EOF and COPY passed")
            cur.execute("CREATE FUNCTION probe_slots(int,int,regclass) RETURNS bigint AS %s, 'probe_pool' "
                        "LANGUAGE C STRICT PARALLEL UNSAFE", (str(module),))
            check_tids(cur, route, verify)
            verify(0)
            # A has two queue slots. Even with three requested workers
            # it must leave one CPU permit free for B.
            cur.execute("SET LOCAL lakehouse.scan_helpers = 3")
            for name, n in (("a", 2), ("b", 1)):
                cur.execute(f"DECLARE {name} NO SCROLL CURSOR FOR " + pool(1) +
                            " FROM generate_series(1,2)")
                probe.expect(cur, n, f"FETCH 1 FROM {name}")
                active = verify(2 if name == "a" else 3)
                if name == "a":
                    first = active
                else:
                    assert first < active
            cur.execute("CLOSE a")
            assert verify(1) == active - first
            conn.rollback()
            copy_after_join()
            print("two portals and rollback passed")

            # Each portal yields one verified file per fetch, then zero
            # on the EOF pull. Suspend it after the first file.
            def suspend(name, mode=5):
                cur.execute(f"DECLARE {name} NO SCROLL CURSOR FOR " + pool(mode) +
                            " FROM generate_series(1,7)")
                probe.expect(cur, 1, f"FETCH 1 FROM {name}")

            def resume(name):
                cur.execute(f"FETCH ALL FROM {name}")
                remaining = cur.fetchall()
                # The first file is read alone. Later ones arrive as they
                # are ready, each once, and the zero marks the end.
                assert remaining.pop() == (0,), remaining
                assert sorted(remaining) == [(2,), (3,), (4,), (5,), (6,)], remaining
                cur.execute(f"CLOSE {name}")

            cur.execute("SET LOCAL lakehouse.scan_helpers = 3")
            suspend("a")
            first = verify(2)
            suspend("b")
            active = verify(3)
            assert first < active

            # The shell checks its own parent's threads and COPY payload.
            # statement_timeout cannot break a deadlock inside fork or
            # pclose. Stop only this disposable server if the check hangs.
            def abort_stall():
                print("timed out during suspended portal COPY or resumption", flush=True)
                subprocess.run([bindir / "pg_ctl", "-D", hold.parent, "-m", "immediate",
                                "-W", "stop"], check=True, timeout=5)

            checks = " && ".join(f"test -d /proc/$PPID/task/{tid}" for tid in active)
            watchdog = Timer(20, abort_stall)
            watchdog.start()
            try:
                cur.execute(f"COPY (SELECT pg_backend_pid()) TO PROGRAM '{checks} && exec grep -qx $PPID'")
                assert cur.rowcount == 1
                assert verify(3) == active
                assert not Path(f"/proc/{pid}/task/{pid}/children").read_text().strip()
                resume("a")
                assert verify(1) == active - first
                resume("b")
                verify(0)
            finally:
                watchdog.cancel()
                watchdog.join()
            conn.rollback()
            print("COPY with two suspended portals and exact resumption passed")

            # Only B loses access. After aborting its savepoint the same
            # backend can spend its permit again while A remains suspended.
            cur.execute("SET LOCAL lakehouse.scan_helpers = 3")
            suspend("a")
            first = verify(2)
            cur.execute("SAVEPOINT allowed")
            suspend("b", 6)
            assert first < verify(3)
            start = len(calls)
            try:
                cur.execute("FETCH 1 FROM b")
                raise AssertionError("revoked portal resumed")
            except psycopg2.errors.InsufficientPrivilege as exc:
                assert exc.diag.message_primary == "lakehouse: scan helper access denied", exc
                cur.execute("ROLLBACK TO allowed")
            assert not calls[start:], calls[start:]
            assert verify(2) == first
            suspend("replacement")
            assert first < verify(3)
            cur.execute("CLOSE replacement")
            assert verify(2) == first
            resume("a")
            verify(0)
            conn.rollback()
            print("revoked portal denied, permit returned and sibling resumed")

            # A partially consumed pass must restart from the pinned
            # session. Rescan cannot acquire new catalog metadata.
            for mode in (7, 10):
                start = len(calls)
                suspend("rescanned", mode)
                verify(2)
                resume("rescanned")
                verify(0)
                assert calls[start:].count(("GET", route)) == 1, calls[start:]
                conn.rollback()
            try:
                cur.execute(pool(8))
                raise AssertionError("rescan started despite grant loss")
            except psycopg2.errors.InsufficientPrivilege as exc:
                assert exc.diag.message_primary == "lakehouse: scan helper access denied", exc
                conn.rollback()
            verify(0)
            print("partial passes with and without a join range rewound at the original pin")

            # A distinct build can retire a partially consumed probe.
            # The unrelated portal must keep its threads and cursor position.
            suspend("unrelated")
            unrelated = verify(2)
            start = len(calls)
            suspend("sibling", 11)
            assert unrelated < verify(3)
            resume("sibling")
            assert verify(2) == unrelated
            assert calls[start:].count(("GET", route)) == 1, calls[start:]
            resume("unrelated")
            verify(0)
            conn.rollback()
            print("build rescan stopped its probe before clearing the range and preserved its peer")

            objects.hold = True
            with ThreadPoolExecutor(1) as executor:
                future = executor.submit(cur.execute, pool(0))
                try:
                    assert objects.waiting.wait(3), calls[-5:]
                    assert calls[-1][0] == "GET" and calls[-1][1].endswith(".parquet"), calls[-5:]
                    verify(2)
                    with closing(psycopg2.connect(**params)) as other, other.cursor() as ctl:
                        probe.expect(ctl, True, f"SELECT pg_cancel_backend({pid})")
                    try:
                        future.result(timeout=2)
                    except psycopg2.errors.QueryCanceled as exc:
                        assert "user request" in str(exc), exc
                    else:
                        raise AssertionError("expected cancellation")
                    verify(0)
                finally:
                    objects.hold = False
                    objects.done.set()
            conn.rollback()
            copy_after_join()
            probe.expect(cur, 3072, pool(0))
            verify(0)
            print("blocked range cancel, COPY and retry passed")
            # Corrupt the first file without changing its length. Require its
            # error again on the next pull. Roll back and read the good file.
            damaged = "/warehouse/probe/f0.parquet"
            start = len(calls)
            good = objects[damaged]
            objects[damaged] = b"!" * len(good)
            try:
                cur.execute(pool(3))
                raise AssertionError("expected a repeated storage error")
            except psycopg2.errors.InternalError_ as exc:
                assert "fixture repeated the same storage error" in str(exc), exc
            finally:
                objects[damaged] = good
            assert ("GET", damaged) in calls[start:], calls[start:]
            conn.rollback()
            copy_after_join()
            probe.expect(cur, 3072, pool(0))
            verify(0)
            print("storage failure, sticky error and retry passed")

            # Keep three permits in a second backend beyond statement end.
            # The server limit is five. Only exit drains this owner.
            cur.execute("SET lakehouse.scan_helpers = 3")
            with closing(psycopg2.connect(**params)) as other, other.cursor() as ctl:
                other_pid = other.get_backend_pid()
                ctl.execute("SET lakehouse.scan_helpers = 3")
                probe.expect(ctl, 3, pool(2))
                other.commit()
                probe.wait_until(lambda: len(tasks(other_pid)) == 4)
                hold.touch()
            try:
                probe.wait_until(lambda: f"fixture drained helpers for {other_pid}" in log.read_text())
                probe.wait_until(lambda: list(tasks(other_pid)) == [other_pid])
                cur.execute("DECLARE c NO SCROLL CURSOR FOR " + pool(4) + " FROM generate_series(1,2)")
                probe.expect(cur, 2, "FETCH 1 FROM c")
                verify(2)
                cur.execute("CLOSE c")
                verify(0)
            finally:
                hold.unlink()
            probe.wait_until(lambda: not Path(f"/proc/{other_pid}").exists())
            cur.execute("DECLARE d NO SCROLL CURSOR FOR " + pool(4) + " FROM generate_series(1,2)")
            probe.expect(cur, 3, "FETCH 1 FROM d")
            verify(3)
            cur.execute("CLOSE d")
            copy_after_join()
            print("backend exit and DSM recovery passed")
        except Exception:
            print("recent fixture requests", calls[-8:])
            raise


def run(bindir, build):
    """Link the same probe against production first, then the test-only core."""
    fixture = Path(__file__).resolve().parent
    lake = fixture.parents[2] / "backend/access/lakehouse"
    includes = subprocess.check_output([bindir / "pg_config", "--includedir-server"], text=True).strip()
    with TemporaryDirectory() as tmp:
        temp = Path(tmp)
        module = temp / "probe_pool.so"

        def link(library):
            subprocess.run(["cc", "-std=gnu17", "-O2", "-ffunction-sections", "-fvisibility=hidden",
                            "-shared", "-fPIC", "-Werror=implicit-function-declaration",
                            "-Wl,--gc-sections", "-Wl,--wrap=pg_datalake_available_parallelism",
                            "-Wl,--wrap=pg_datalake_scan_helpers_stop_all",
                            "-Wl,--wrap=pg_datalake_join_clear", "-I", lake, "-I", build, "-I", includes, fixture / "scan-helper-backend.c",
                            lake / "scan_helper_admission.c", lake / "read_planning.c",
                            lake / "reader_admission.c",
                            lake / "top_filter.c",
                            lake / "batch_fill.c", library,
                            "-lpthread", "-ldl", "-lm", "-o", module], check=True)

        link(build / "libpgdatalake_core.a")
        check(bindir, module, production=True)
        # Reuse dependencies in a private target. Never replace a Meson
        # archive or write a fixture artifact to the normal Cargo target.
        target = temp / "target"
        subprocess.run(["cp", "-a", "--reflink=auto", build / "rust-target", target], check=True)
        subprocess.run(["cargo", "rustc", "-p", "pgdatalake-core", "--lib", "--release",
                        "--locked", "--target-dir", target, "--", "--cfg",
                        "pgdatalake_backend_fixture", "-Cdebug-assertions=yes"],
                       cwd=lake / "core", check=True)
        link(target / "release/libpgdatalake_core.a")
        check(bindir, module, production=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--build", type=Path, required=True)
    args = parser.parse_args()
    run(args.bindir.resolve(), args.build.resolve())
