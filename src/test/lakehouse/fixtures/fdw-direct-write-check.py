#!/usr/bin/env python3
"""FDW direct append (module 05b): the F1-F11 qualification cases.

One fixture database against a fake REST origin that serves real Parquet
files (the base table), records every commitTable request and every object
PUT, and can fault a commit on demand (a concurrent writer moving `main`,
a lost reply, a failed commit).  Rows are read back three ways: through the
FDW, with pyarrow from the committed data files (the independent oracle),
and from the metadata the catalog serves.  Run with PG* and psql pointing
at a disposable cluster (fork build, or the stock PG19 package with
--stock).

`--stock` runs the foreign tables alone, and says so (LEFT_OUT). The package
for PostgreSQL 19 has managed tables too, and stock-managed-check.py covers
what they share with these cases only in part: it writes, changes and
publishes them, and meets no conflict, no cancelled commit and no lost reply.
"""

import io
import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Thread
from uuid import uuid4

import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
analyze = import_module("managed-analyze-check")
from publication_fixture import sql  # noqa: E402

HEAD = analyze.HEAD
materialize = analyze.materialize		# (score long, label string), snapshot HEAD
BASE_ROWS = 100


def rows_of(body):
    """Every (score, label) of one Parquet data file, in file order."""
    table = pq.read_table(io.BytesIO(body))
    return list(zip(table.column("score").to_pylist(),
                    table.column("label").to_pylist()))


@contextmanager
def write_origin(objects, tables, hooks):
    """Catalog + object store for several tables of one namespace.

    `tables` maps a table name to {"route", "pointer"}; `objects` holds the
    pointer's metadata and the base files.  Every POST is applied as a real
    catalog would (the new snapshot becomes `main`, the metadata moves to a
    fresh versioned location) and recorded.  `hooks` faults commits:
      delay_config        seconds to stall the next GET /v1/config (once)
      move_main_before    {table: snapshot id} a concurrent writer's append
                          lands on `main` before this table's first commit,
                          which is answered 409 with conflict_type
      conflict_always     tables whose every commit is answered 409
      conflict_type       the error type of those 409 answers
      fail_status         {table: http status} answered, nothing applied
      drop_reply          tables whose commit is applied but answered 504
      before_load         what to call before the next load of a table is answered
      before_data         what to call before the next read of a data file is answered
      fail_loads          tables whose every load is answered 503
      moved_by_loads      tables that another writer appends to after every
                          answer to a load of them
      sent_twice          tables whose commit is applied and answered with the
                          conflict that its second copy meets
    """
    # the metadata document of each table, by its object-store path
    state = {name: {"pointer": t["pointer"],
                    "metadata": objects["/" + t["pointer"].split("://", 1)[1]],
                    "generation": 0} for name, t in tables.items()}
    posts, puts, loads = [], [], []
    hooks = dict(hooks or {})
    hooks.setdefault("conflict_type", "CommitFailedException")

    def foreign_snapshot(md, snapshot_id):
        """A concurrent writer's (empty) append on top of md's current head."""
        parent = md["current-snapshot-id"]
        cur = next(s for s in md["snapshots"] if s["snapshot-id"] == parent)
        return {"snapshot-id": snapshot_id, "parent-snapshot-id": parent,
                "sequence-number": int(md.get("last-sequence-number", 0)) + 1,
                "schema-id": cur.get("schema-id", 0), "timestamp-ms": 2,
                "manifest-list": cur["manifest-list"],
                "summary": {"operation": "append"}}

    def move_main(st, md, snapshot_id):
        fs = foreign_snapshot(md, snapshot_id)
        md["snapshots"].append(fs)
        md["current-snapshot-id"] = fs["snapshot-id"]
        md["refs"] = {"main": {"type": "branch", "snapshot-id": fs["snapshot-id"]}}
        md["last-sequence-number"] = fs["sequence-number"]
        new_metadata(st, md)

    def new_metadata(st, md):
        """Every commit writes a metadata document of its own."""
        st["metadata"] = json.dumps(md).encode()
        st["generation"] += 1
        base, _, ext = st["pointer"].rpartition(".")
        st["pointer"] = f"{base}-v{st['generation']}.{ext}"
        objects["/" + st["pointer"].split("://", 1)[1]] = st["metadata"]

    class Origin(BaseHTTPRequestHandler):
        def reply(self, status, body, ctype=None):
            self.send_response(status)
            if ctype:
                self.send_header("Content-Type", ctype)
            if self.command == "PUT":
                # the object-store client reads the ETag of what it stored
                self.send_header("ETag", '"fixture"')
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def conflict(self, message):
            self.reply(409, json.dumps({"error": {
                "type": hooks["conflict_type"], "message": message}}).encode(),
                "application/json")

        def commit(self, name, body):
            req = json.loads(body)
            posts.append((name, req))
            st = state[name]
            md = json.loads(st["metadata"])
            code = hooks.get("fail_status", {}).get(name)
            if code is not None:
                return self.reply(code, b"")
            move = hooks.get("move_main_before")
            if move and name in move:
                move_main(st, md, move.pop(name))
                return self.conflict("requirement failed: main was moved by another writer")
            if name in hooks.get("conflict_always", ()):
                return self.conflict("requirement failed: main was moved by another writer")
            added = [u["snapshot"] for u in req.get("updates", [])
                     if u.get("action") == "add-snapshot"]
            snap = dict(added[0]) if added else None
            if snap is not None:
                snap.setdefault("schema-id", 0)
                md["current-snapshot-id"] = snap["snapshot-id"]
                md["refs"] = {"main": {"type": "branch",
                                       "snapshot-id": snap["snapshot-id"]}}
                md["snapshots"] = md.get("snapshots", []) + [snap]
                md["last-sequence-number"] = int(md.get("last-sequence-number", 0)) + 1
                new_metadata(st, md)
            if callback := hooks.pop("before_success", None):
                callback(st)
            if cancel := hooks.pop("cancel_after_post", None):
                cancel()
                return self.reply(504, b"")
            if name in hooks.get("drop_reply", ()):
                return self.reply(504, b"")
            if name in hooks.get("sent_twice", ()):
                return self.conflict("requirement failed: main was moved by the first copy")
            self.reply(200, json.dumps({
                "metadata-location": st["pointer"],
                "metadata": json.loads(st["metadata"])}).encode(),
                "application/json")

        def respond(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            if self.command == "PUT":
                if self.path.endswith(".parquet") and hooks.pop("stall_data_once", False):
                    if cancel := hooks.pop("cancel_in_put", None):
                        cancel()
                    time.sleep(2)
                    return
                if self.path.endswith(".parquet") and hooks.get("fail_prefix") and self.path.startswith(hooks["fail_prefix"]):
                    return self.reply(500, b"")
                if self.path.endswith(".parquet") and hooks.pop("fail_data_once", False):
                    return self.reply(500, b"")
                objects[self.path] = body
                puts.append((self.path, len(body)))
                return self.reply(200, b"")
            if self.command == "POST":
                name = next((n for n, t in tables.items()
                             if self.path == t["route"]), None)
                if name is None:
                    return self.send_error(404)
                return self.commit(name, body)
            if self.command == "GET" and hooks.get("delay_config") \
                    and self.path.startswith("/v1/config"):
                time.sleep(hooks.pop("delay_config"))
            name = next((n for n, t in tables.items()
                         if self.path == t["route"]), None)
            if name is not None:
                loads.append(name)
                if callback := hooks.pop("before_load", None):
                    callback()
                if name in hooks.get("fail_loads", ()):
                    return self.reply(503, b"")
                data = json.dumps({
                    "metadata-location": state[name]["pointer"],
                    "metadata": json.loads(state[name]["metadata"])}).encode()
                if name in hooks.get("moved_by_loads", ()):
                    move_main(state[name], json.loads(state[name]["metadata"]), 7_000_000 + len(loads))
            elif self.path in objects:
                if self.path.endswith(".parquet") and (callback := hooks.pop("before_data", None)):
                    callback()
                data = objects[self.path]
            else:
                return self.send_error(404)
            size = len(data)
            byte_range = self.headers.get("Range")
            extra = None
            if byte_range:
                start_s, _, end_s = byte_range.removeprefix("bytes=").partition("-")
                start, end = int(start_s), int(end_s) if end_s else size - 1
                if start >= size:
                    return self.send_error(416)
                extra = ("Content-Range", f"bytes {start}-{min(end, size - 1)}/{size}")
                data = data[start:end + 1]
                self.send_response(206)
            else:
                self.send_response(200)
            self.send_header("ETag", '"fixture"')
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            if extra:
                self.send_header(*extra)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield {"url": f"http://127.0.0.1:{server.server_port}",
                   "posts": posts, "puts": puts, "loads": loads,
                   "state": state, "hooks": hooks, "objects": objects}
        finally:
            server.shutdown()
            worker.join()


def data_files(origin, location):
    """(path, rows) of every data file PUT under one table's location."""
    prefix = "/" + location.split("://", 1)[1] + "/data/"
    return [(path, rows_of(origin["objects"][path]))
            for path, _ in origin["puts"] if path.startswith(prefix)]


def avro_records(data):
    """The records of one Avro document held in memory (manifest or list)."""
    from avro.datafile import DataFileReader
    from avro.io import DatumReader

    with NamedTemporaryFile(suffix=".avro") as f:
        f.write(data)
        f.flush()
        with open(f.name, "rb") as fo:
            with DataFileReader(fo, DatumReader()) as reader:
                return list(reader)


def referenced_data_files(origin, table):
    """The data files (object-store paths) the table's current snapshot's
    manifests reference."""
    md = json.loads(origin["state"][table]["metadata"])
    if md["current-snapshot-id"] is None:
        return set()
    snap = next(s for s in md["snapshots"]
                if s["snapshot-id"] == md["current-snapshot-id"])
    listing = avro_records(origin["objects"]["/" + snap["manifest-list"].split("://", 1)[1]])
    files = set()
    for entry in listing:
        manifest = origin["objects"]["/" + entry["manifest_path"].split("://", 1)[1]]
        for rec in avro_records(manifest):
            files.add("/" + rec["data_file"]["file_path"].split("://", 1)[1])
    return files


def uploaded_data_files(origin, location):
    return {"/" + path.lstrip("/") for path, _ in origin["puts"]
            if path.startswith("/" + location.split("://", 1)[1] + "/data/")}


def context_bytes(db, name):
    """total_bytes of one backend memory context in a fresh session (0 if absent)."""
    got = sql(db, "SELECT coalesce((SELECT total_bytes FROM pg_backend_memory_contexts "
                  f"WHERE name = '{name}'), 0)")
    return int(got)


def current_snapshot(origin, table):
    return json.loads(origin["state"][table]["metadata"])["current-snapshot-id"]


def text_sorted(values):
    """The order of ORDER BY score::text, label (C collation)."""
    return sorted(values, key=lambda s: tuple(s.split(":", 1)))


def committed_rows(db, name):
    got = sql(db, f"SELECT coalesce(string_agg(score::text || ':' || label, ',' "
                  f"ORDER BY score::text, label), '') FROM {name}")
    return [] if not got else got.split(",")


def expect_error(db, statement, sqlstate, *words):
    """The statement fails with sqlstate and a message holding every word."""
    try:
        sql(db, statement)
    except RuntimeError as e:
        assert f"ERROR:  {sqlstate}:" in str(e), (sqlstate, str(e))
        for word in words:
            assert word in str(e), (word, str(e))
        return str(e)
    raise AssertionError(f"not refused ({sqlstate}): {statement}")


class Case:
    def __init__(self, db, origin, locations):
        self.db, self.origin, self.locations = db, origin, locations

    def sql(self, statement):
        return sql(self.db, statement)

    def resets(self):
        self.origin["posts"].clear()
        self.origin["puts"].clear()
        self.origin["loads"].clear()

    def snapshot_posts(self, table):
        return [req for name, req in self.origin["posts"] if name == table]

    def report(self, **kv):
        print(json.dumps(kv), flush=True)


def b12_parent_upload(c):
    """A child may trigger the first PUT for a still-live parent."""
    c.resets()
    before = committed_rows(c.db, "ev_b")
    c.origin["hooks"]["fail_data_once"] = True
    expect_error(c.db, r"""
        SET lakehouse.direct_stage_max_size = 0;
        BEGIN;
        INSERT INTO ev_b VALUES (111, 'outer');
        SAVEPOINT s;
        \set ON_ERROR_STOP off
        INSERT INTO ev_b VALUES (222, 'child');
        \set ON_ERROR_STOP on
        ROLLBACK TO s;
        COMMIT;
    """, "08000", "earlier file flush or discard failed")
    assert "fail_data_once" not in c.origin["hooks"]
    assert not c.snapshot_posts("eventsb")
    assert committed_rows(c.db, "ev_b") == before
    c.origin["hooks"]["stall_data_once"] = True
    expect_error(c.db, """
        SET lakehouse.direct_stage_max_size = 0;
        BEGIN;
        INSERT INTO ev_b VALUES (111, 'outer');
        SAVEPOINT s;
        SET statement_timeout = '500ms';
        INSERT INTO ev_b VALUES (222, 'child');
    """, "57014", "statement timeout")
    assert "stall_data_once" not in c.origin["hooks"]
    assert not c.snapshot_posts("eventsb")
    c.report(case="b12-parent-upload-refused-and-interruptible")


def b13_commit_cancellation(c, stock):
    """Only a pre-catalog cancellation proves that nothing committed."""
    hooks = c.origin["hooks"]
    app = "cancel_" + c.db

    def cancel():
        assert c.sql(f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                     f"WHERE datname = current_database() AND application_name = '{app}'") == "t"

    prefix = f"SET application_name = '{app}'; "
    if not stock:
        for mode in ("cow", "staged"):
            c.sql(f"CREATE TABLE cancel_{mode}(score bigint, label text) USING lakehouse "
                  f"WITH(write_mode='{mode}'); SELECT lakehouse.attach_table("
                  f"'cancel_{mode}', '{c.db}.eventsb', 'fdwcat')")
        c.resets()
        hooks.update(stall_data_once=True, cancel_in_put=cancel)
        expect_error(c.db, prefix + "BEGIN; INSERT INTO cancel_cow VALUES (110, 'cow'); COMMIT",
                     "57014", "canceling statement")
        assert not c.snapshot_posts("eventsb")

    for name in (["ev_b"] if stock else ["ev_b", "cancel_cow", "cancel_staged"]):
        c.resets()
        command = f"INSERT INTO {name} VALUES (113, '{name}')"
        if name == "cancel_staged":
            c.sql(command)
            command = "SELECT lakehouse.publish_staged('cancel_staged')"
        hooks["cancel_after_post"] = cancel
        expect_error(c.db, prefix + command, "40003")
        assert len(c.snapshot_posts("eventsb")) == 1
        assert f"113:{name}" in committed_rows(c.db, "ev_b")
    c.report(case="b13-cancel-preserves-unknown")
    if not stock:
        # Replay the lost staged reply. Open sees the original object.
        # A later lookup sees two definitions of the same carrier.
        state = c.origin["state"]["eventsb"]
        original = state["metadata"]
        md = json.loads(original)
        md["snapshots"].insert(0, dict(md["snapshots"][0],
                                      **{"snapshot-id": md["current-snapshot-id"]}))
        pending = ("SELECT count(*) FROM lakehouse.lakehouse_delta_segments "
                   "WHERE relid='cancel_staged'::regclass AND NOT published")
        assert c.sql(pending) == "1"
        c.resets()
        c.sql(f"CREATE TABLE adopt_staged(score bigint, label text) USING lakehouse "
              f"WITH(write_mode='staged'); SELECT lakehouse.attach_table("
              f"'adopt_staged', '{c.db}.eventsb', 'fdwcat')")
        state["metadata"] = json.dumps(md).encode()
        expect_error(c.db, "SELECT lakehouse.adopt_base('adopt_staged')", "08000", "duplicate snapshot ID")
        expect_error(c.db, command, "58030", "duplicate snapshot ID")
        state["metadata"] = json.dumps(dict(json.loads(original), **{"table-uuid": str(uuid4())})).encode()
        expect_error(c.db, command, "58030", "table identity changed")
        assert c.sql(pending) == "1"
        state["metadata"] = original
        assert c.sql(command) == "1" and c.sql(pending) == "0"
        assert c.sql("SELECT count(*) FROM cancel_staged WHERE label='cancel_staged'") == "1"
        assert not c.origin["puts"] and not c.origin["posts"]
        c.report(case="staged-recovery-ambiguous-carrier")
        # TRUNCATE defers until PRE_COMMIT, when the relation can be gone.
        assert int(c.sql("SELECT count(*) FROM ev_b")) > 0
        c.sql("BEGIN; TRUNCATE cancel_cow; DROP TABLE cancel_cow; COMMIT")
        assert c.sql("SELECT count(*) FROM ev_b") == "0"
        c.report(case="b14-deferred-truncate-drop")


def f1_f2(c):
    """F1 commit, F2 rollback and savepoint rollback."""
    base = committed_rows(c.db, "ev")
    assert len(base) == BASE_ROWS, base
    c.resets()
    c.sql("BEGIN; INSERT INTO ev VALUES (1001, 'one'), (1002, 'two'); COMMIT")
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, posts
    req = posts[0]
    reqs = req["requirements"]
    assert {"type": "assert-table-uuid", "uuid": str(c.uuid)} in reqs, reqs
    assert {"type": "assert-ref-snapshot-id", "ref": "main",
            "snapshot-id": HEAD} in reqs, reqs
    # the append asserts the base's current schema id and the spec its files
    # were written for, like an overwrite (module 05b §8)
    assert {"type": "assert-current-schema-id", "current-schema-id": 0} in reqs, reqs
    assert {"type": "assert-default-spec-id", "default-spec-id": 0} in reqs, reqs
    snaps = [u["snapshot"] for u in req["updates"] if u["action"] == "add-snapshot"]
    assert len(snaps) == 1 and snaps[0]["summary"]["operation"] == "append", req["updates"]
    assert int(snaps[0]["summary"]["added-data-files"]) == 1, snaps[0]["summary"]
    assert snaps[0]["parent-snapshot-id"] == HEAD, snaps[0]
    new = snaps[0]["snapshot-id"]
    assert current_snapshot(c.origin, "events") == new
    # exact read-back, the independent oracle, the pinned old snapshot
    got_rows = committed_rows(c.db, "ev")
    assert got_rows == text_sorted(base + ["1001:one", "1002:two"]), (got_rows[:5], got_rows[-5:], len(got_rows))
    files = data_files(c.origin, c.locations["events"])
    assert len(files) == 1, files
    assert sorted(files[0][1]) == [(1001, "one"), (1002, "two")], files
    assert c.sql("SELECT count(*) FROM ev_old") == str(BASE_ROWS)
    c.report(case="f1-append-commit", snapshot=new, files=len(files))

    # F2: ROLLBACK posts nothing and writes nothing (rows are staged C-side)
    c.resets()
    c.sql("BEGIN; INSERT INTO ev VALUES (2001, 'gone'); ROLLBACK")
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    # F2: a savepoint's rows are pruned; the committed append excludes them
    c.sql("BEGIN; INSERT INTO ev VALUES (1003, 'kept'); SAVEPOINT s; "
          "INSERT INTO ev VALUES (2002, 'rolled-back'); ROLLBACK TO s; "
          "INSERT INTO ev VALUES (1004, 'kept-too'); COMMIT")
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, posts
    files = data_files(c.origin, c.locations["events"])
    assert sorted(r for _, f in files for r in f) == [(1003, "kept"), (1004, "kept-too")], files
    got = committed_rows(c.db, "ev")
    assert "2002:rolled-back" not in got and {"1003:kept", "1004:kept-too"} <= set(got), got
    # one data file for the surviving rows, and the committed snapshot's
    # manifest list is one this transaction wrote: nothing else was uploaded
    assert len(files) == 1, files
    snap = [u["snapshot"] for u in posts[0]["updates"] if u["action"] == "add-snapshot"][0]
    assert "/" + snap["manifest-list"].split("://", 1)[1] in [p for p, _ in c.origin["puts"]], snap
    c.report(case="f2-rollback-and-savepoint", files=len(files))
    # a transaction whose every insert was rolled back leaves no snapshot
    before = current_snapshot(c.origin, "events")
    c.resets()
    c.sql("BEGIN; SAVEPOINT s; INSERT INTO ev VALUES (2003, 'gone'); ROLLBACK TO s; COMMIT")
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    assert current_snapshot(c.origin, "events") == before


def f3_batch(c):
    """F3 COPY across the batch boundary: 2500 rows in three 1000-row
    ExecForeignBatchInsert calls, one snapshot, one file, every row exact."""
    before = int(c.sql("SELECT count(*) FROM ev"))
    c.resets()
    n = 2500
    lines = "".join(f"{g}\tg{g % 7}\n" for g in range(1, n + 1))
    # psql -q prints no command tag: the inserted count is read back instead
    got = sql(c.db, f"COPY ev FROM STDIN;\n{lines}\\.\nSELECT count(*) FROM ev")
    assert got == str(before + n), got
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, posts
    files = data_files(c.origin, c.locations["events"])
    assert len(files) == 1, files
    rows = sorted(r for _, f in files for r in f)
    assert len(rows) == n and rows[0] == (1, "g1") and rows[-1] == (n, f"g{n % 7}"), rows[:3]
    c.report(case="f3-copy-batch-boundary", rows=n, files=len(files))


def f3_rollover(c, stock):
    """F3: narrow output fits one 32 MiB file beyond the obsolete 64-byte guess."""
    before = int(c.sql("SELECT count(*) FROM ev"))
    c.resets()
    n = 530000 if not stock else 2500
    lines = "".join(f"{g}\tr{g % 3}\n" for g in range(1, n + 1))
    if stock:
        got = sql(c.db, f"COPY ev FROM STDIN;\n{lines}\\.\nSELECT count(*) FROM ev")
        want = 1
    else:
        got = sql(c.db, f"SET lakehouse.target_file_size = 32768; "
                        f"COPY ev FROM STDIN;\n{lines}\\.\n"
                        f"RESET lakehouse.target_file_size; SELECT count(*) FROM ev")
        want = 1
    assert got == str(before + n), got
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, posts
    snap = [u["snapshot"] for u in posts[0]["updates"] if u["action"] == "add-snapshot"][0]
    files = data_files(c.origin, c.locations["events"])
    assert int(snap["summary"]["added-data-files"]) == len(files) == want, (snap["summary"], files)
    assert int(snap["summary"]["added-records"]) == n, snap["summary"]
    sizes = [size for path, size in c.origin["puts"] if any(path == p for p, _ in files)]
    assert all(size <= 32768 * 1024 for size in sizes), sizes
    assert sum(len(f) for _, f in files) == n, [len(f) for _, f in files]
    c.report(case="f3-copy-file-size-rollover", rows=n, files=len(files), bytes=sizes)


def f4_conflict(c):
    """F4 a concurrent writer moves main: rebased once; a non-rebaseable
    change is 40001 with no partial state."""
    c.resets()
    c.origin["hooks"]["move_main_before"] = {"events": 7000001}
    c.sql("BEGIN; INSERT INTO ev VALUES (3001, 'rebased'); COMMIT")
    del c.origin["hooks"]["move_main_before"]
    posts = c.snapshot_posts("events")
    assert len(posts) == 2, [(p["requirements"]) for p in posts]
    assert {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 7000001} \
        in posts[1]["requirements"], posts[1]["requirements"]
    snap = [u["snapshot"] for u in posts[1]["updates"] if u["action"] == "add-snapshot"][0]
    assert snap["parent-snapshot-id"] == 7000001, snap
    assert current_snapshot(c.origin, "events") == snap["snapshot-id"]
    assert "3001:rebased" in committed_rows(c.db, "ev")
    mine = [s for s in json.loads(c.origin["state"]["events"]["metadata"])["snapshots"]
            if s["snapshot-id"] not in (HEAD, 7000001)]
    assert sum(1 for s in mine if s["parent-snapshot-id"] == 7000001) == 1, mine
    c.report(case="f4-concurrent-append-rebased", posts=len(posts))

    # every attempt conflicts: 40001, no snapshot, the data file is an orphan;
    # the bound is lakehouse.commit_retries (default 3) attempts after the first
    before = current_snapshot(c.origin, "events")
    c.origin["hooks"]["conflict_always"] = {"events"}
    try:
        # the GUC bounds the attempts after the first: the default 3 → four
        # POSTs, one retry → two, zero → one
        # Lakekeeper names its two conflicts itself; a 409 of any other type
        # leaves the outcome unknown and is not sent again
        for setting, attempts, kind, state in (
                ("", 1 + 3, "CatalogCommitConflicts", "40001"),
                ("", 1 + 3, "ConcurrentUpdateError", "40001"),
                ("", 1, "RequestInProgress", "40003"),
                ("", 1 + 3, "CommitFailedException", "40001"),
                ("SET lakehouse.commit_retries = 1; ", 2, "CommitFailedException", "40001"),
                ("SET lakehouse.commit_retries = 0; ", 1, "CommitFailedException", "40001")):
            c.resets()
            c.origin["hooks"]["conflict_type"] = kind
            expect_error(c.db, f"{setting}BEGIN; INSERT INTO ev VALUES (3002, 'never'); COMMIT",
                         state, "direct append to foreign table \"ev\" failed")
            posts = c.snapshot_posts("events")
            assert len(posts) == attempts, (setting or "default", kind, [p["requirements"] for p in posts])
    finally:
        c.origin["hooks"]["conflict_always"] = set()
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, [p["requirements"] for p in posts]
    assert current_snapshot(c.origin, "events") == before
    # the rows left PostgreSQL only as an orphan data file; no snapshot
    # references anything this transaction wrote
    files = data_files(c.origin, c.locations["events"])
    assert len(files) == 1 and sorted(files[0][1]) == [(3002, "never")], files
    served = c.origin["state"]["events"]["metadata"].decode()
    assert all(path[1:] not in served for path, _ in c.origin["puts"]), c.origin["puts"]


def f5_cancel(c):
    """F5 statement_timeout while the writer opens the table: nothing is
    committed, and the next transaction stages and commits normally."""
    c.resets()
    # two rounds: a one-row COPY (the cancel lands right after the open) and a
    # multi-batch COPY (it lands between batches)
    for n in (1, 3000):
        c.origin["hooks"]["delay_config"] = 2.0
        lines = "".join(f"{g}\tcanceled\n" for g in range(n))
        expect_error(c.db, "SET statement_timeout = '300ms'; "
                     f"COPY ev FROM STDIN;\n{lines}\\.\nRESET statement_timeout",
                     "57014", "canceling statement due to statement timeout")
        assert c.origin["posts"] == [], (n, c.origin["posts"])
    c.sql("INSERT INTO ev VALUES (4001, 'after-cancel')")
    assert len(c.snapshot_posts("events")) == 1, c.origin["posts"]
    assert "4001:after-cancel" in committed_rows(c.db, "ev")
    c.report(case="f5-cancel-releases-session")


def f6_permissions(c):
    """F6 core refuses a role without INSERT; a definer's-rights view stages
    with the view owner's mapping; identity is per role."""
    c.sql("CREATE ROLE fw_reader NOLOGIN; GRANT USAGE ON SCHEMA public TO fw_reader; "
          "GRANT SELECT ON ev TO fw_reader")
    loads = len(c.origin["loads"])
    expect_error(c.db, "SET ROLE fw_reader; INSERT INTO ev VALUES (5001, 'no-grant'); RESET ROLE",
                 "42501", "permission denied for foreign table ev")
    assert len(c.origin["loads"]) == loads, c.origin["loads"]
    # a mapping is per role: the reader's own INSERT has none to stage with
    c.sql("GRANT INSERT ON ev TO fw_reader")
    expect_error(c.db, "SET ROLE fw_reader; INSERT INTO ev VALUES (5001, 'no-mapping'); RESET ROLE",
                 "42704", "user mapping not found")
    # the definer's-rights view stages through the VIEW OWNER's mapping
    c.sql("CREATE VIEW ev_v AS SELECT * FROM ev; GRANT INSERT ON ev_v TO fw_reader")
    c.resets()
    c.sql("SET ROLE fw_reader; INSERT INTO ev_v VALUES (5002, 'via-view'); RESET ROLE")
    assert len(c.snapshot_posts("events")) == 1, c.origin["posts"]
    assert "5002:via-view" in committed_rows(c.db, "ev")
    c.sql("GRANT SELECT ON ev_v TO fw_reader")
    assert c.sql("SET ROLE fw_reader; SELECT count(*) FROM ev_v; RESET ROLE") \
        == str(c.sql("SELECT count(*) FROM ev"))
    # one identity per table per transaction
    c.sql("CREATE ROLE fw_other NOLOGIN; GRANT USAGE ON SCHEMA public TO fw_other; "
          "GRANT INSERT ON ev TO fw_other; "
          "CREATE USER MAPPING FOR fw_other SERVER fdwcat OPTIONS "
          "(s3_access_key 'fixture', s3_secret_key 'fixture-secret'); "
          "CREATE VIEW ev_o WITH (security_invoker = false) AS SELECT * FROM ev; "
          "ALTER VIEW ev_o OWNER TO fw_other; GRANT INSERT ON ev_o TO CURRENT_USER")
    c.resets()
    expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (5003, 'first'); "
                       "INSERT INTO ev_o VALUES (5004, 'other-role'); COMMIT",
                 "55000", "already being written in this transaction under another role's identity")
    assert c.origin["posts"] == [], c.origin["posts"]
    # DROP OWNED takes the roles' privileges and the second role's mapping
    c.sql("DROP VIEW ev_o, ev_v; DROP OWNED BY fw_reader, fw_other; DROP ROLE fw_other, fw_reader")
    c.report(case="f6-permissions")


def f7_refusals(c):
    """F7 the catalog-dependent refusals of module 05b §3."""
    c.resets()
    # table absent from the catalog: no implicit CREATE TABLE
    c.sql("CREATE FOREIGN TABLE ev_absent (score bigint, label text) SERVER fdwcat "
          "OPTIONS (table 'ns_absent.events', writable 'true')")
    loads = list(c.origin["loads"])
    expect_error(c.db, "INSERT INTO ev_absent VALUES (1, 'x')", "08000",
                 "could not open a write session for foreign table \"ev_absent\"")
    assert c.origin["loads"] == loads, c.origin["loads"]
    # a column the Iceberg table lacks
    c.sql("CREATE FOREIGN TABLE ev_extra (score bigint, label text, extra int) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events', writable 'true')")
    expect_error(c.db, "INSERT INTO ev_extra VALUES (1, 'x', 1)", "08000",
                 "column extra is not in table")
    # a column whose TYPE differs from the Iceberg table's: the file would
    # carry the local type under the table's field id, so the writer refuses
    # the session at the first staged row (after its one load of the table)
    c.sql("CREATE FOREIGN TABLE ev_narrow (score bigint, label integer) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events', writable 'true')")
    loads = len(c.origin["loads"])
    expect_error(c.db, "INSERT INTO ev_narrow VALUES (1, 2)", "08000",
                 "could not open a write session for foreign table \"ev_narrow\"",
                 "column label of table events has type String in its current schema; "
                 "the definition writes Int")
    assert len(c.origin["loads"]) == loads + 1, c.origin["loads"]
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    # an unsupported cell value is refused at the commit, before any request
    c.resets()
    c.sql("CREATE FOREIGN TABLE ev_dates (score bigint, d date) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events_dates', writable 'true')")
    expect_error(c.db, "INSERT INTO ev_dates VALUES (1, 'infinity')", "22008",
                 "infinite date")
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    # the shared codec's NaN refusal, pinned on this face (the managed face
    # pins it in staged_insert): at the commit, before any request
    c.resets()
    c.sql("CREATE FOREIGN TABLE ev_nan (score bigint, f float8) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events_nan', writable 'true'); "
          "CREATE FOREIGN TABLE ev_wide (score bigint, label text, f float8) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events_wide', writable 'true')")
    expect_error(c.db, "INSERT INTO ev_nan VALUES (1, 'NaN'::float8)", "0A000",
                 "NaN is not supported")
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    # the read-only control (T6) on the same origin: no request — INSERT and COPY
    c.resets()
    expect_error(c.db, "INSERT INTO ev_ro VALUES (1, 'x')", "0A000",
                 "cannot insert into foreign table \"ev_ro\"")
    expect_error(c.db, "COPY ev_ro FROM STDIN;\n1\tx\n\\.\n", "0A000",
                 "cannot insert into foreign table \"ev_ro\"")
    assert c.origin["loads"] == [] and c.origin["posts"] == [], (c.origin["loads"], c.origin["posts"])
    # two-phase commit cannot span the catalog commit
    c.resets()
    expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (6001, 'prepared'); PREPARE TRANSACTION 'fw1'",
                 "0A000", "two-phase commit is not supported with lakehouse foreign-table writes")
    assert c.origin["posts"] == [], c.origin["posts"]
    # the columns changed within the transaction after a write
    expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (6002, 'a'); "
                       "ALTER FOREIGN TABLE ev ADD COLUMN extra int; "
                       "INSERT INTO ev VALUES (6003, 'b', 1); COMMIT",
                 "55000", "columns of foreign table \"ev\" changed within the transaction")
    # RETURNING ordinary columns reports the inserted row
    returning = c.sql("INSERT INTO ev VALUES (6004, 'ret') RETURNING score, label")
    assert returning == "6004|ret", repr(returning)
    c.report(case="f7-refusals")


def f7_unsupported_table(c, stock):
    """A table that the writer does not support, on every path that opens a
    write session: 0A000 with the writer's reason, and nothing written. The
    table's repair by another engine is all that a retry needs."""
    state = c.origin["state"]["events_part"]
    original = dict(state)

    def serve(document):
        state["pointer"] = f"{c.locations['events_part']}/{uuid4().hex}.json"
        state["metadata"] = json.dumps(document).encode()
        c.origin["objects"]["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]

    plain = json.loads(original["metadata"])
    v3 = dict(plain, **{"format-version": 3, "next-row-id": 0})
    partitioned = dict(plain, **{
        "partition-specs": plain["partition-specs"] + [{"spec-id": 1, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "score", "transform": "identity"}]}],
        "default-spec-id": 1, "last-partition-id": 1000})
    c.sql("CREATE FOREIGN TABLE ev_gate (score bigint, label text) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events_part', writable 'true')")
    rewrite = "SELECT * FROM lakehouse.rewrite_data_files('{}', 1)"
    foreign = "could not open a write session for foreign table \"ev_gate\""
    paths = [("INSERT INTO ev_gate VALUES (1, 'x')", foreign),
             ("COPY ev_gate FROM STDIN;\n1\tx\n\\.\n", foreign),
             (rewrite.format("ev_gate"), "could not open the rewrite session")]
    if not stock:
        for mode in ("cow", "staged"):
            c.sql(f"CREATE TABLE gate_{mode} (score bigint, label text) USING lakehouse "
                  f"WITH (write_mode = '{mode}'); "
                  f"SELECT lakehouse.attach_table('gate_{mode}', '{c.ns}.events_part', 'fdwcat')")
        # rows that commit locally wait for their publish
        c.sql("INSERT INTO gate_staged VALUES (2, 'waiting')")
        paths += [("INSERT INTO gate_cow VALUES (1, 'x')", "could not open write session"),
                  ("SELECT lakehouse.publish_staged('gate_staged')", "could not open write session"),
                  (rewrite.format("gate_cow"), "could not open the rewrite session")]
    for document, reason in ((v3, "is format-version V3; this writer emits v2"),
                             (partitioned, "is partitioned; this writer emits unpartitioned tables only")):
        serve(document)
        c.resets()
        for statement, opening in paths:
            err = expect_error(c.db, statement, "0A000", opening, reason)
            assert "config error" not in err, err
        assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
        assert c.origin["loads"].count("events_part") >= len(paths), c.origin["loads"]
    # a wrong definition of a supported table keeps its class on the rewrite too
    serve(plain)
    c.sql("CREATE FOREIGN TABLE ev_gate_extra (score bigint, extra text) SERVER fdwcat "
          "OPTIONS (table '" + c.ns + ".events_part', writable 'true')")
    expect_error(c.db, rewrite.format("ev_gate_extra"), "08000", "could not open the rewrite session",
                 "Check the mapping, table format and complete schema.")
    if not stock:
        assert c.sql("SELECT lakehouse.publish_staged('gate_staged')") == "1"
        c.sql("INSERT INTO gate_cow VALUES (3, 'cow')")
        c.sql("DROP TABLE gate_cow, gate_staged")
    c.sql("INSERT INTO ev_gate VALUES (4, 'foreign')")
    assert committed_rows(c.db, "ev_gate") == ([] if stock else ["2:waiting", "3:cow"]) + ["4:foreign"]
    c.sql("DROP FOREIGN TABLE ev_gate, ev_gate_extra")
    state.update(original)
    c.report(case="f7-unsupported-table")


def f8_lost_reply(c):
    """F8 the catalog commits and the reply is lost: 40003, one snapshot, no
    automatic retry."""
    c.resets()
    c.origin["hooks"]["drop_reply"] = {"events"}
    try:
        expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (7001, 'maybe'); COMMIT", "40003",
                     "direct append to foreign table \"ev\" failed",
                     "check the Iceberg table's history before retrying")
    finally:
        c.origin["hooks"]["drop_reply"] = set()
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, posts
    snap = [u["snapshot"] for u in posts[0]["updates"] if u["action"] == "add-snapshot"][0]
    assert current_snapshot(c.origin, "events") == snap["snapshot-id"]
    assert "7001:maybe" in committed_rows(c.db, "ev")
    c.report(case="f8-lost-reply", posts=len(posts))


def f9_dump(c):
    """F9 pg_dump round-trips the option and no secret."""
    dump = subprocess.run([os.getenv("PG_DUMP", "pg_dump"), "--schema-only",
                           "-t", "ev", "-t", "ev_ro", c.db],
                          capture_output=True, text=True, timeout=60,
                          env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    assert dump.returncode == 0, dump.stderr
    out = dump.stdout
    assert "CREATE FOREIGN TABLE public.ev (" in out and "writable 'true'" in out, out
    ro = out.split("CREATE FOREIGN TABLE public.ev_ro (")[1].split(";")[0]
    assert "writable" not in ro, ro
    for secret in ("s3_secret_key", "fixture-secret", "s3_access_key", "fixture"):
        assert secret not in out, secret
    c.report(case="f9-dump-roundtrip")


def f10_two_tables(c):
    """F10 the second table's commit fails: the first stays committed and the
    error names it.  Then the same over six pairs of foreign tables, both
    write orders each: the order is first-write order whatever OIDs the
    tables draw, so a hash-ordered commit cannot pass by the luck of a draw
    (whatever order the entry hash yields for a pair, one arrangement
    disagrees with it)."""
    c.resets()
    c.origin["hooks"]["fail_status"] = {"eventsb": 500}
    err = expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (8001, 'a'); "
                             "INSERT INTO ev_b VALUES (8002, 'b'); COMMIT", "40003",
                       "direct append to foreign table \"ev_b\" failed",
                       "table(s) ev were already committed",
                       "may have applied this commit too", "Do not repeat the transaction")
    c.origin["hooks"]["fail_status"] = {}
    a_snaps = [u["snapshot"] for req in c.snapshot_posts("events")
               for u in req["updates"] if u["action"] == "add-snapshot"]
    b_snaps = [u["snapshot"] for req in c.snapshot_posts("eventsb")
               for u in req["updates"] if u["action"] == "add-snapshot"]
    assert len(a_snaps) == 1 and len(b_snaps) == 1, (a_snaps, b_snaps)
    assert current_snapshot(c.origin, "events") == a_snaps[0]["snapshot-id"]
    assert current_snapshot(c.origin, "eventsb") == c.b_head
    assert "8001:a" in committed_rows(c.db, "ev")
    assert committed_rows(c.db, "ev_b") == []

    pairs = []
    for k in range(6):
        a, b = f"ev_a{k}", f"ev_b{k}"
        c.sql(f"CREATE FOREIGN TABLE {a} (score bigint, label text) SERVER fdwcat "
              f"OPTIONS (table '{c.ns}.events', writable 'true'); "
              f"CREATE FOREIGN TABLE {b} (score bigint, label text) SERVER fdwcat "
              f"OPTIONS (table '{c.ns}.eventsb', writable 'true')")
        pairs.append((a, b))
    for a, b in pairs:
        # the failing table is the one written second; the first stays
        for first, second, fails, stays in ((a, b, "eventsb", "events"),
                                            (b, a, "events", "eventsb")):
            c.origin["hooks"]["fail_status"] = {fails: 500}
            before = current_snapshot(c.origin, stays)
            expect_error(c.db, f"BEGIN; INSERT INTO {first} VALUES (8100, 'first'); "
                         f"INSERT INTO {second} VALUES (8200, 'second'); COMMIT", "40003",
                         f'direct append to foreign table "{second}" failed',
                         f"table(s) {first} were already committed")
            assert current_snapshot(c.origin, stays) != before, (first, second)
    # a failure at the FIRST table commits nothing and names nothing
    a, b = pairs[0]
    c.origin["hooks"]["fail_status"] = {"events": 500}
    before = (current_snapshot(c.origin, "events"), current_snapshot(c.origin, "eventsb"))
    err = expect_error(c.db, f"BEGIN; INSERT INTO {a} VALUES (8101, 'a'); "
                             f"INSERT INTO {b} VALUES (8201, 'b'); COMMIT", "40003",
                       f'direct append to foreign table "{a}" failed')
    assert "already committed" not in err, err
    assert (current_snapshot(c.origin, "events"),
            current_snapshot(c.origin, "eventsb")) == before
    c.origin["hooks"]["fail_status"] = {}
    c.sql("DROP FOREIGN TABLE " + ", ".join(x for pr in pairs for x in pr))
    # Rollover may fail during the buffered push, before the second
    # table reaches its catalog commit. The first commit is still durable.
    c.resets()
    c.sql("ALTER FOREIGN TABLE ev_b OPTIONS (ADD parquet_row_group_rows '1', "
          "ADD parquet_compression 'uncompressed')")
    c.origin["hooks"]["fail_prefix"] = "/" + c.locations["eventsb"].split("://", 1)[1] + "/"
    expect_error(c.db, "BEGIN; INSERT INTO ev VALUES (104, 'first'); "
                 "INSERT INTO ev_b SELECT i, 'second' FROM generate_series(1,16384) i; COMMIT",
                 "22000", "could not stage row", "table(s) ev were already committed")
    del c.origin["hooks"]["fail_prefix"]
    assert len(c.snapshot_posts("events")) == 1 and not c.snapshot_posts("eventsb")
    c.sql("ALTER FOREIGN TABLE ev_b OPTIONS (DROP parquet_row_group_rows, DROP parquet_compression)")
    c.report(case="f10-second-table-fails", committed="ev", ordered_pairs=len(pairs))


def f10_conflicts(c, stock):
    """F10 with a conflict: 40001 says that nothing happened, so it is only for
    a transaction that has no table committed yet. Two managed tables, or one of
    each face, commit in an order of their own, so each pair meets both ends.
    And a conflict that answers the second copy of a commit is a success."""
    hooks, tables = c.origin["hooks"], ("events", "eventsb")
    kept = {t: dict(c.origin["state"][t]) for t in tables}
    names = {("foreign", "events"): "ev", ("foreign", "eventsb"): "ev_b"}
    if not stock:
        for t in tables:
            names["managed", t] = f"cow_{t}"
            c.sql(f"CREATE TABLE cow_{t}(score bigint, label text) USING lakehouse "
                  f"WITH(write_mode='cow'); SELECT lakehouse.attach_table("
                  f"'cow_{t}', '{c.db}.{t}', 'fdwcat')")

    def insert(name):
        return f"INSERT INTO {name} VALUES (8300, 'conflict'); "

    faces = ("foreign",) if stock else ("foreign", "managed")
    for pair in [(f, g) for f in faces for g in faces]:
        name = {t: names[f, t] for f, t in zip(pair, tables)}
        cases = [("".join(map(insert, name.values())))]
        if pair == ("managed", "managed"):
            cases.append("TRUNCATE " + ", ".join(name.values()) + "; ")
        for body in cases:
            seen = []
            for fails, other in (tables, tables[::-1]):
                if "TRUNCATE" in body:  # an empty table has nothing to commit
                    c.sql("".join(map(insert, name.values())))
                before = current_snapshot(c.origin, other)
                hooks["conflict_always"] = {fails}
                # the session's next transaction writes the refused table alone:
                # nothing is left of the first one's list
                try:
                    err = c.sql(f"\\set ON_ERROR_STOP off\nBEGIN; {body}COMMIT;\n\\set ON_ERROR_STOP on\n"
                                f"\\warn second\n{insert(name[fails])}")
                except RuntimeError as e:
                    err = str(e)
                hooks["conflict_always"] = set()
                first, _, second = err.partition("second\n")
                stays = current_snapshot(c.origin, other) != before
                seen.append(stays)
                for text, committed in ((first, stays), (second, False)):
                    where = (pair, fails, stays, err)
                    assert f"ERROR:  {'40003' if committed else '40001'}:" in text, where
                    assert "main was moved" in text, where
                    assert (f"table(s) {name[other]} were already committed" in text) == committed, where
                    assert ("Do not repeat the transaction" in text) == committed, where
                    assert ("retry the transaction" in text) != committed, where
            assert sorted(seen) == [False, True], (pair, body, seen)
    # every table that is committed is named
    c.sql(f"CREATE FOREIGN TABLE ev_a2 (score bigint, label text) SERVER fdwcat "
          f"OPTIONS (table '{c.ns}.events', writable 'true')")
    hooks["conflict_always"] = {"eventsb"}
    expect_error(c.db, f"BEGIN; {insert('ev')}{insert('ev_a2')}{insert('ev_b')}COMMIT", "40003",
                 "table(s) ev, ev_a2 were already committed")
    hooks["conflict_always"] = set()
    hooks["fail_status"] = {"eventsb": 400}
    expect_error(c.db, f"BEGIN; {insert('ev')}{insert('ev_b')}COMMIT", "08000",
                 "table(s) ev were already committed", "Do not repeat the transaction")
    hooks["fail_status"] = {}
    c.sql("DROP FOREIGN TABLE ev_a2")
    if not stock:
        # TRUNCATE refuses a table that moved between its loads, and a staged
        # one whose published base is not the newest
        c.sql(f"CREATE TABLE staged_b(score bigint, label text) USING lakehouse "
              f"WITH(write_mode='staged'); SELECT lakehouse.attach_table('staged_b', '{c.db}.eventsb', 'fdwcat'); "
              "SELECT lakehouse.adopt_base('staged_b')")
        for table, state, words in (("cow_eventsb", "40001", "source snapshot changed concurrently"),
                                    ("staged_b", "55000", "published base is behind the catalog")):
            hooks["moved_by_loads"] = {"eventsb"}
            for first in ("", insert("ev"), insert("cow_events")):
                before = current_snapshot(c.origin, "events")
                # managed tables are all checked before one commits; a foreign table commits first
                landed = first == insert("ev")
                err = expect_error(c.db, f"BEGIN; {first}TRUNCATE {table}; COMMIT",
                                   "40003" if landed else state, words)
                assert (current_snapshot(c.origin, "events") != before) == landed, (table, first)
                assert ("Do not repeat the transaction" in err) == landed, err
                assert ("were already committed" in err) == landed, err
            hooks["moved_by_loads"] = set()
        # an error that is not about a commit says it too
        hooks["fail_loads"] = {"eventsb"}
        expect_error(c.db, f"BEGIN; {insert('ev')}TRUNCATE cow_eventsb; COMMIT", "08000", "could not reach the catalog",
                     "table(s) ev were already committed", "Do not repeat the transaction")
        del hooks["fail_loads"]
        c.sql("DROP TABLE staged_b")
    hooks["sent_twice"] = {"events"}
    for face in faces:
        name = names[face, "events"]
        for statement in [insert(name)] + ([f"TRUNCATE {name}; "] if face == "managed" else []):
            for retries in (0, 3):
                c.resets()
                rows = int(c.sql(f"SELECT count(*) FROM {name}"))
                c.sql(f"SET lakehouse.commit_retries = {retries}; {statement}")
                [post] = c.snapshot_posts("events")
                [snap] = [u["snapshot"] for u in post["updates"] if u["action"] == "add-snapshot"]
                assert current_snapshot(c.origin, "events") == snap["snapshot-id"]
                left = rows + 1 if "INSERT" in statement else 0
                assert int(c.sql(f"SELECT count(*) FROM {name}")) == left, (statement, retries, rows)
                if not left:
                    break  # an empty table truncates to itself
    del hooks["sent_twice"]
    for t in tables:
        c.origin["state"][t].update(kept[t])
    if not stock:
        c.sql("DROP TABLE cow_events, cow_eventsb")
    c.report(case="f10-conflict-after-a-landed-commit", faces=faces)


def f11_canary(c):
    """F11 one single-row transaction = one snapshot = one data file."""
    c.resets()
    n = 5
    for g in range(n):
        c.sql(f"INSERT INTO ev VALUES ({9000 + g}, 'canary')")
    posts = c.snapshot_posts("events")
    files = data_files(c.origin, c.locations["events"])
    assert len(posts) == n and len(files) == n, (len(posts), len(files))
    sizes = [size for path, size in c.origin["puts"] if any(path == p for p, _ in files)]
    c.report(case="f11-fragmentation-canary", transactions=n, snapshots=len(posts),
             data_files=len(files), data_file_bytes=sizes,
             metadata_objects=len([1 for p, _ in c.origin["puts"] if "/metadata/" in p]))


def b_cases(c, stock):
    """Module 05c: bounded staging. Below lakehouse.direct_stage_max_size the
    rows are staged as before (B6); above it they stream into the writer,
    one file per subtransaction run, discardable by subtransaction id."""
    location = c.locations["events"]

    # B6: below the threshold (the default) the rows are staged in the
    # transaction's memory: the entry's rows context holds them; and F2's
    # one-file-across-a-savepoint case already pins the staged commit.
    c.resets()
    got = sql(c.db, "BEGIN; INSERT INTO ev VALUES (60001, 'b6'); "
                    f"SELECT total_bytes > 0 FROM pg_backend_memory_contexts WHERE name = 'lakehouse FDW rows'; "
                    "ROLLBACK")
    assert got == "t", got
    assert c.origin["posts"] == [], c.origin["posts"]

    # B1: a COPY past the threshold streams: the entry's context stays small
    # once the COPY is done (the rows are in the writer), and every row lands
    # in one snapshot.
    c.resets()
    before = int(sql(c.db, "SELECT count(*) FROM ev"))
    n = 200000
    lines = "".join(f"{700000 + g}\tb1-{g}\n" for g in range(n))
    got = sql(c.db, f"SET lakehouse.direct_stage_max_size = '1MB'; "
                    f"BEGIN; COPY ev FROM STDIN;\n{lines}\\.\n"
                    "SELECT name || ':' || total_bytes FROM pg_backend_memory_contexts "
                    "WHERE name IN ('lakehouse FDW write', 'lakehouse FDW rows') ORDER BY name; "
                    "COMMIT; RESET lakehouse.direct_stage_max_size")
    # the rows context is gone; the entry's own context holds bookkeeping only
    got_lines = got.splitlines()
    rows_ctx = [x for x in got_lines if x.startswith("lakehouse FDW rows:")]
    entry_bytes = int(next(x for x in got_lines if x.startswith("lakehouse FDW write:")).split(":")[1])
    assert rows_ctx == [], got
    assert entry_bytes < 1024 * 1024, got
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, len(posts)
    assert int(sql(c.db, "SELECT count(*) FROM ev")) == before + n
    files = data_files(c.origin, location)
    assert sum(len(f) for _, f in files) == n, [len(f) for _, f in files]
    # the snapshot carries every earlier file too: this commit's files are
    # all referenced
    assert {p for p, _ in files} <= referenced_data_files(c.origin, "events")
    c.report(case="b1-streamed-copy", rows=n, entry_context_bytes=entry_bytes, files=len(files))

    # B2: streamed rows, ROLLBACK: no snapshot; the uploaded objects are
    # orphans (never referenced)
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; "
              "BEGIN; INSERT INTO ev VALUES (910001, 'b2'); SAVEPOINT s; INSERT INTO ev VALUES (910002, 'b2'); "
              "ROLLBACK; RESET lakehouse.direct_stage_max_size")
    assert c.origin["posts"] == [], c.origin["posts"]
    assert len(uploaded_data_files(c.origin, location)) == 1, c.origin["puts"]
    assert sql(c.db, "SELECT count(*) FROM ev WHERE score IN (910001, 910002)") == "0"
    c.report(case="b2-streamed-rollback", orphans=1)

    # B3: streamed rows, ROLLBACK TO: the committed snapshot holds the first
    # and third statements only; the savepoint's file was uploaded and is
    # unreferenced
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; "
              "INSERT INTO ev VALUES (921001, 'b3-a'), (921002, 'b3-a'), (921003, 'b3-a'); "
              "SAVEPOINT s; INSERT INTO ev VALUES (922011, 'b3-b'), (922012, 'b3-b'); "
              "SAVEPOINT s2; INSERT INTO ev VALUES (922021, 'b3-b2'); "
              "ROLLBACK TO s; "
              "INSERT INTO ev VALUES (923101, 'b3-c'), (923102, 'b3-c'), (923103, 'b3-c'); "
              "COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT string_agg(score::text, ',' ORDER BY score) FROM ev WHERE score BETWEEN 921001 AND 923999") \
        == "921001,921002,921003,923101,923102,923103"
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, len(posts)
    referenced = referenced_data_files(c.origin, "events")
    uploaded = uploaded_data_files(c.origin, location)
    # A's file, the savepoint's file, C's file were uploaded; only A's and C's
    # are referenced
    orphan = uploaded - referenced
    assert len(orphan) == 1, (uploaded, referenced)
    orphan_rows = rows_of(c.origin["objects"][next(iter(orphan))])
    assert sorted(r[0] for r in orphan_rows) == [922011, 922012], orphan_rows
    referenced_now = {p for p in referenced if p in uploaded}
    assert sum(len(rows_of(c.origin["objects"][p])) for p in referenced_now) == 6
    c.report(case="b3-streamed-savepoint-rollback", orphans=1)

    # B4: a released savepoint's rows stay; a rollback to a savepoint taken
    # before them drops them too
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; "
              "INSERT INTO ev VALUES (931001, 'b4-t0'); SAVEPOINT a; INSERT INTO ev VALUES (932011, 'b4-a1'); "
              "RELEASE a; SAVEPOINT b; INSERT INTO ev VALUES (933021, 'b4-b1'); ROLLBACK TO b; "
              "INSERT INTO ev VALUES (934101, 'b4-t1'); COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT string_agg(score::text, ',' ORDER BY score) FROM ev WHERE score BETWEEN 931001 AND 934999") \
        == "931001,932011,934101"
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; SAVEPOINT s_outer; "
              "INSERT INTO ev VALUES (935001, 'b4-t0'); SAVEPOINT a; INSERT INTO ev VALUES (936011, 'b4-a1'); "
              "RELEASE a; ROLLBACK TO s_outer; COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT count(*) FROM ev WHERE score BETWEEN 935001 AND 936999") == "0"
    assert c.origin["posts"] == [], c.origin["posts"]
    c.report(case="b4-released-savepoint")

    # B5: every streamed row rolled back: the pending count is zero, so no
    # snapshot and no commit request — with and without an uploaded orphan
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; SAVEPOINT s; "
              "INSERT INTO ev VALUES (941001, 'b5'), (941002, 'b5'); ROLLBACK TO s; COMMIT; "
              "RESET lakehouse.direct_stage_max_size")
    assert c.origin["posts"] == [] and c.origin["puts"] == [], (c.origin["posts"], c.origin["puts"])
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; SAVEPOINT s; "
              "INSERT INTO ev VALUES (942001, 'b5'), (942002, 'b5'); SAVEPOINT s2; "
              "INSERT INTO ev VALUES (942011, 'b5'); ROLLBACK TO s; COMMIT; "
              "RESET lakehouse.direct_stage_max_size")
    assert c.origin["posts"] == [] and len(uploaded_data_files(c.origin, location)) == 1, (c.origin["posts"], c.origin["puts"])
    assert sql(c.db, "SELECT count(*) FROM ev WHERE score BETWEEN 941000 AND 942999") == "0"
    c.report(case="b5-all-streamed-rows-rolled-back")

    # B7: in streamed mode each subtransaction run below the file target is
    # its own file, in one snapshot (top, savepoint, top again after RELEASE)
    c.resets()
    runs = ["".join(f"{960000 + g}\tb7-{g}\n" for g in range(r * 10000, (r + 1) * 10000)) for r in range(3)]
    sql(c.db, "SET lakehouse.direct_stage_max_size = 0; BEGIN; "
              f"COPY ev FROM STDIN;\n{runs[0]}\\.\nSAVEPOINT s; COPY ev FROM STDIN;\n{runs[1]}\\.\nRELEASE s; "
              f"COPY ev FROM STDIN;\n{runs[2]}\\.\nCOMMIT; RESET lakehouse.direct_stage_max_size")
    posts = c.snapshot_posts("events")
    assert len(posts) == 1, len(posts)
    snap = next(u["snapshot"] for u in posts[0]["updates"] if u["action"] == "add-snapshot")
    assert int(snap["summary"]["added-data-files"]) == 3, snap["summary"]
    assert int(snap["summary"]["added-records"]) == 30000, snap["summary"]
    assert len(referenced_data_files(c.origin, "events") & uploaded_data_files(c.origin, location)) == 3
    assert sql(c.db, "SELECT count(*) FROM ev WHERE score BETWEEN 960000 AND 989999") == "30000"
    c.report(case="b7-file-per-subtransaction-run", files=3)

    # B9: the same highly compressible input crosses the old JSON bound
    # three times but fits one physical file in either admission mode.
    n9 = 100000
    pad = "k" * 1000
    lines = "".join(f"{1000000 + g}\tb9-{g}-{pad}\n" for g in range(n9))
    lengths = []
    for limit in (0, 262144):
        c.resets()
        sql(c.db, f"SET lakehouse.direct_stage_max_size = {limit}; SET lakehouse.target_file_size = 32768; "
                  f"BEGIN; COPY ev FROM STDIN;\n{lines}\\.\nCOMMIT; "
                  "RESET lakehouse.target_file_size; RESET lakehouse.direct_stage_max_size")
        posts = c.snapshot_posts("events")
        assert len(posts) == 1, len(posts)
        snap = next(u["snapshot"] for u in posts[0]["updates"] if u["action"] == "add-snapshot")
        files = data_files(c.origin, location)
        assert int(snap["summary"]["added-data-files"]) == len(files) == 1, snap["summary"]
        path, records = files[0]
        assert len(records) == n9
        size = next(size for key, size in c.origin["puts"] if key == path)
        assert 0 < size < 32 * 1024 * 1024, size
        lengths.append(size)
    assert lengths[0] == lengths[1], lengths
    c.report(case="b9-output-rollover", files=1, bytes=lengths)


def b10_switch_failure(c):
    """B10 (module 05c §7 item 5): the switch to streamed mode is all or
    nothing. A push in the switch can fail catchably — the shared codec
    refuses a NaN float when the row is rendered, and below the threshold a
    row is rendered for the first time at the switch or at PRE_COMMIT. On
    failure the switch discards everything it pushed (uploaded files become
    orphans), returns the entry to staged mode and re-raises: the abort
    callback then prunes the staged arrays by subtransaction id, and
    PRE_COMMIT pushes the survivors through the plain push. So a recovered
    statement's rows never land and nothing is pushed twice."""
    def wide_insert(first, count):
        """A statement whose rows are wide enough to cross a 16 kB staging
        threshold while it runs, with a NaN float on its fourth row (the
        codec refuses it only when the row is rendered)."""
        return (f"INSERT INTO ev_wide SELECT g, repeat('x', 1100), "
                f"CASE WHEN g = {first + 3} THEN 'NaN'::float8 ELSE 1.5 END "
                f"FROM generate_series({first}, {first + count - 1}) g")

    # a PL/pgSQL EXCEPTION block around the failing INSERT: the block's rows
    # (three pushed before the refusal, the rest never pushed) all vanish,
    # the row after the block lands, once
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = '16kB'; "
              "CREATE OR REPLACE FUNCTION b10_block() RETURNS void LANGUAGE plpgsql AS $$ "
              "BEGIN "
              "  BEGIN "
              f"    {wide_insert(1, 12)}; "
              "  EXCEPTION WHEN feature_not_supported THEN NULL; "
              "  END; "
              "  INSERT INTO ev_wide VALUES (999, 'after', 1.5); "
              "END $$; "
              "BEGIN; SELECT b10_block(); COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT string_agg(score::text, ',' ORDER BY score) FROM ev_wide") == "999"
    assert len(c.snapshot_posts("events_wide")) == 1
    assert sum(len(f) for _, f in data_files(c.origin, c.locations["events_wide"])) == 1
    c.report(case="b10-switch-failure-exception-block")

    # a SAVEPOINT around the failing INSERT, rolled back: the outer rows
    # staged below the threshold were pushed by the switch before the
    # failure and commit exactly once; the savepoint's rows never land
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = '16kB'; BEGIN; "
              f"INSERT INTO ev_wide SELECT g, repeat('x', 100), 1.5 FROM generate_series(101, 103) g; "
              "SAVEPOINT s;\n\\set ON_ERROR_STOP off\n"
              f"{wide_insert(1, 12)};\n\\set ON_ERROR_STOP on\n"
              "ROLLBACK TO s; "
              "INSERT INTO ev_wide VALUES (9999, 'after', 1.5); "
              "COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT string_agg(score::text, ',' ORDER BY score) FROM ev_wide "
                     "WHERE score > 1000 OR score BETWEEN 101 AND 103") == "101,102,103,9999"
    assert sql(c.db, "SELECT count(*) FROM ev_wide WHERE score <= 12") == "0"
    assert len(c.snapshot_posts("events_wide")) == 1
    # the failed switch's file (the three outer rows, uploaded before the
    # failure, then discarded) is an orphan; the commit references the
    # second switch's two files — the outer rows (one subtransaction run)
    # and the row after the rollback — four rows in all
    referenced = referenced_data_files(c.origin, "events_wide") & uploaded_data_files(c.origin, c.locations["events_wide"])
    assert len(referenced) == 2, referenced
    assert sum(len(f) for p, f in data_files(c.origin, c.locations["events_wide"]) if p in referenced) == 4
    assert sum(len(f) for _, f in data_files(c.origin, c.locations["events_wide"])) == 7
    c.report(case="b10-switch-failure-savepoint")


def b11_switch_first_push(c):
    """B11 (module 05c §7 item 5): the switch is all or nothing. An outer
    row the codec refuses (a NaN float staged below the threshold) is
    rendered for the first time by the switch an inner statement triggers;
    the inner statement recovers, and the outer row's refusal comes back
    loudly at COMMIT instead of the outer rows vanishing from a committed
    transaction."""
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = '16kB'; "
              "CREATE OR REPLACE FUNCTION b11_block() RETURNS void LANGUAGE plpgsql AS $$ "
              "BEGIN "
              "  BEGIN "
              "    INSERT INTO ev_wide SELECT g, repeat('x', 1100), 1.5 FROM generate_series(201, 212) g; "
              "  EXCEPTION WHEN feature_not_supported THEN NULL; "
              "  END; "
              "END $$; "
              "BEGIN; "
              "INSERT INTO ev_wide VALUES (200, repeat('x', 100), 'NaN'::float8); "
              "SAVEPOINT s; SELECT b11_block(); RELEASE s; "
              "INSERT INTO ev_wide VALUES (99999, 'after', 1.5); "
              "COMMIT; RESET lakehouse.direct_stage_max_size",
               error="0A000: lakehouse")  # the codec's NaN refusal, raised at COMMIT
    assert c.origin["posts"] == [], c.origin["posts"]
    assert sql(c.db, "SELECT count(*) FROM ev_wide "
                     "WHERE score IN (200, 99999) OR score BETWEEN 201 AND 212") == "0"
    # the control: the same outer row without the NaN commits everything once
    c.resets()
    sql(c.db, "SET lakehouse.direct_stage_max_size = '16kB'; "
              "BEGIN; "
              "INSERT INTO ev_wide VALUES (200, repeat('x', 100), 1.5); "
              "SAVEPOINT s; SELECT b11_block(); RELEASE s; "
              "INSERT INTO ev_wide VALUES (99999, 'after', 1.5); "
              "COMMIT; RESET lakehouse.direct_stage_max_size")
    assert sql(c.db, "SELECT string_agg(score::text, ',' ORDER BY score) FROM ev_wide "
                     "WHERE score IN (200, 99999) OR score BETWEEN 201 AND 212") \
        == ",".join(str(s) for s in [200] + list(range(201, 213)) + [99999])
    assert len(c.snapshot_posts("events_wide")) == 1
    c.report(case="b11-switch-first-push-refusal")


EVOLVED = ("old_field", "old_empty", "invalid_root", "invalid_schema", "stale_type", "physical_field", "large_text")


def evolved_files(directory, location, uid, name):
    """A dropped field and its same-name replacement must never alias."""
    import base64
    import pyarrow as pa
    from embedded_reader_fixture import parquet_schema

    fields = [dict(analyze.FIELDS[0], id=3), analyze.FIELDS[1]]
    old_id = name not in ("physical_field", "stale_type", "large_text")
    empty = name == "old_empty"
    physical = parquet_schema(analyze.FIELDS if old_id else fields)
    hint = parquet_schema(fields)
    if name == "invalid_root":
        physical = hint = parquet_schema([*analyze.FIELDS, dict(fields[0], name="newscore"),
                                          dict(fields[0], id=0, name="extra")])
    if name == "stale_type":
        hint = pa.schema([pa.field("score", pa.timestamp("ms")), hint.field("label")])
    elif name == "large_text":
        hint = pa.schema([hint.field("score"), hint.field("label").with_type(pa.large_string())])
    elif not old_id:
        hint = pa.schema([f.remove_metadata() for f in hint])
    paths = []
    for i in range(3):
        path = directory / f"input{i}.parquet"
        with pq.ParquetWriter(path, physical, store_schema=False) as writer:
            writer.add_key_value_metadata({"ARROW:schema": base64.b64encode(hint.serialize())})
            if not empty:
                values = [pa.array([41+i]), pa.array([f"row{i}"])]
                if name == "invalid_root":
                    values.extend([pa.array([90+i]), pa.array([0])])
                writer.write_table(pa.Table.from_arrays(values, schema=physical))
        paths.append(path)
    analyze.write_snapshot(directory, location, uid, fields, paths, int(not empty))
    path = directory / "metadata.json"
    md = json.loads(path.read_bytes())
    md["schemas"] = [{"type": "struct", "schema-id": 0, "fields": analyze.FIELDS},
                     {"type": "struct", "schema-id": 1, "fields": fields}]
    md["current-schema-id"] = 1
    if name == "invalid_schema":
        fields[0]["id"] = fields[1]["id"]
    path.write_text(json.dumps(md))


def repair_field_ids(c):
    for name in EVOLVED:
        c.sql(f"CREATE FOREIGN TABLE {name}(score bigint,label text) SERVER fdwcat "
              f"OPTIONS (table '{c.db}.{name}', writable 'true')")
        if name in ("invalid_schema", "stale_type"):
            c.resets()
            options = ("",) if name == "invalid_schema" else (",exact=>true", ",dry_run=>false")
            for option in options:
                expect_error(c.db, f"SELECT * FROM lakehouse.rewrite_data_files('{name}',{HEAD}{option})", "0A000")
            assert not c.origin["puts"] and not c.origin["posts"]
            continue
        query = f"SELECT array_agg(score ORDER BY label) FROM {name}"
        before = c.sql(query)
        c.resets()
        for option in ("exact => true", "dry_run => false"):
            call = f"SELECT status FROM lakehouse.rewrite_data_files('{name}',{HEAD},{option})"
            if name not in ("physical_field", "large_text"):
                assert before == {"old_field": "{NULL,NULL,NULL}", "old_empty": "",
                                  "invalid_root": "{41,42,43}"}[name]
                expect_error(c.db, call, "0A000")
                assert not c.origin["puts"] and not c.origin["posts"]
            else:
                assert before == "{41,42,43}"
                if option.startswith("exact"):
                    assert c.sql(call) == "exact"
                else:
                    app = "repair_cancel_" + c.db
                    def cancel(_):
                        assert c.sql(f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                                     f"WHERE datname=current_database() AND application_name='{app}'") == "t"
                    c.origin["hooks"]["before_success"] = cancel
                    expect_error(c.db, f"SET application_name='{app}'; " + call, "40003", "reconcile")
                    [(path, _)] = data_files(c.origin, c.locations[name])
                    schema = pq.read_schema(io.BytesIO(c.origin["objects"][path]))
                    assert schema.field("score").nullable and not schema.field("label").nullable, schema
                    c.resets()
                    assert c.sql(call) == "replayed"
                    assert not c.origin["posts"] and not c.origin["puts"]
            assert c.sql(query) == before
    c.report(case="repair-physical-field-ids")


def repair_binary(c):
    c.sql("CREATE FOREIGN TABLE repair_bytes(score bigint, label bytea) SERVER fdwcat "
          f"OPTIONS (table '{c.db}.repair_binary', writable 'true')")
    for i in range(3):
        c.sql(f"INSERT INTO repair_bytes VALUES ({i},decode('ff0001','hex')), "
              f"({i},decode('','hex')), ({i},NULL)")
    pin = current_snapshot(c.origin, "repair_binary")
    before = c.sql("SELECT score, coalesce(encode(label,'hex'),'NULL') FROM repair_bytes ORDER BY 1,2")
    c.resets()
    def call(option):
        return json.loads(c.sql("SELECT row_to_json(r) FROM lakehouse.rewrite_data_files("
                                f"'repair_bytes', {pin}, {option}) r"))
    plan = call("exact => true")
    assert not c.origin["puts"] and not c.origin["posts"]
    def diverge(state):
        md = json.loads(state["metadata"])
        md["snapshots"][-1]["manifest-list"] = md["snapshots"][0]["manifest-list"]
        c.origin["objects"]["/" + state["pointer"].split("://", 1)[1]] = json.dumps(md).encode()

    c.origin["hooks"]["before_success"] = diverge
    stmt = f"SELECT * FROM lakehouse.rewrite_data_files('repair_bytes', {pin}, dry_run => false)"
    expect_error(c.db, stmt, "40003", "reconcile")
    state = c.origin["state"]["repair_binary"]
    state["pointer"] = f"{c.locations['repair_binary']}/{uuid4().hex}.json"
    c.origin["objects"]["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]
    result = call("dry_run => false")
    assert result["status"] == "replayed" and len(c.snapshot_posts("repair_binary")) == 1
    assert plan["bytes_out"] == result["bytes_out"]
    assert c.sql("SELECT score, coalesce(encode(label,'hex'),'NULL') FROM repair_bytes ORDER BY 1,2") == before
    [(_, rows)] = data_files(c.origin, c.locations["repair_binary"])
    assert sorted(rows, key=repr) == sorted(
        [(i, b) for i in range(3) for b in (bytes.fromhex("ff0001"), b"", None)], key=repr)
    c.report(case="repair-binary")


def repair_commit_fences(c, stock=False):
    """Reuse the fault origin for replacement conflicts and dropped replies."""
    c.sql(f"CREATE FOREIGN TABLE repair_input(score bigint, label text) SERVER fdwcat "
          f"OPTIONS (table '{c.db}.repair', writable 'true')")
    for i in range(3):
        c.sql(f"INSERT INTO repair_input VALUES ({i}, 'same')")
    c.sql("INSERT INTO repair_input SELECT g, md5(g::text) FROM generate_series(4, 1000) g")
    before = committed_rows(c.db, "repair_input")
    inventory = "SELECT file_path FROM lakehouse.data_files('repair_input') WHERE file_size_in_bytes > 4096"
    keep = c.sql(inventory)
    assert keep and "\n" not in keep
    source = c.sql("SELECT max(snapshot_id_resolved) FROM lakehouse.data_files('repair_input')")

    def replace(pin):
        return ("SELECT row_to_json(r) FROM lakehouse.rewrite_data_files("
                f"'repair_input', {pin}, target_size => '128MB', max_input_file_bytes => 4096, dry_run => false) r")

    state = c.origin["state"]["repair"]

    def duplicate_inline_head(pin):
        # Keep the metadata object read at open intact. Only the fresh
        # inline view has a second, inconsistent definition of the head.
        original = state["metadata"]
        md = json.loads(original)
        md["snapshots"].append(dict(md["snapshots"][-1],
                                    **{"manifest-list": md["snapshots"][0]["manifest-list"]}))
        state["metadata"] = json.dumps(md).encode()
        c.resets()
        expect_error(c.db, replace(pin), "40001")
        assert not c.origin["posts"] and not c.origin["puts"]
        state["metadata"] = original

    def catalog_target(mib):
        md = json.loads(state["metadata"])
        md.setdefault("properties", {}).update({
            "write.target-file-size-bytes": str(mib << 20),
            "write.parquet.row-group-size-bytes": str(64 << 20)})
        state["metadata"] = json.dumps(md).encode()
        state["pointer"] = f"{c.locations['repair']}/{uuid4().hex}.json"
        c.origin["objects"]["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]

    duplicate_inline_head(source)
    original = state.copy()
    broken = json.loads(state["metadata"])
    broken["last-sequence-number"] = 1
    state["metadata"] = json.dumps(broken).encode()
    catalog_target(128)
    c.resets()
    expect_error(c.db, replace(source), "40001")
    assert not c.origin["puts"] and not c.origin["posts"]
    state.update(original)
    # A damaged sequence must not propagate to a carried or deleted
    # entry. Give each test input a fresh immutable manifest and list.
    from avro.datafile import DataFileReader, DataFileWriter
    from avro.io import DatumReader, DatumWriter
    import avro.schema
    from io import BytesIO

    def alter_avro(uri, mutate, headers=None, defect=None):
        blob = c.origin["objects"]["/" + uri.split("://", 1)[1]]
        with DataFileReader(BytesIO(blob), DatumReader()) as reader:
            definition = json.loads(reader.GetMeta("avro.schema"))
            if defect:
                fields = definition["fields"]
                if defect == "missing_file_content":
                    fields = next(f for f in fields if f["name"] == "data_file")["type"]["fields"]
                name = defect if defect in ("sequence_number", "min_sequence_number") else "content"
                content = next(f for f in fields if f["name"] == name)
                if defect == "long_content":
                    content["type"] = "long"
                else:
                    fields.remove(content)
            schema = avro.schema.parse(json.dumps(definition))
            meta = reader.meta.copy()
            rows = list(reader)
        if defect == "missing_file_content":
            rows[0]["data_file"].pop("content")
        elif defect in ("missing_list_content", "sequence_number", "min_sequence_number"):
            for row in rows:
                row.pop("content" if defect == "missing_list_content" else defect)
        mutate(rows)
        out = BytesIO()
        with DataFileWriter(out, DatumWriter(), schema) as writer:
            for key, value in (meta | (headers or {})).items():
                if not key.startswith("avro.") and value is not None:
                    writer.SetMeta(key, value)
            for row in rows:
                writer.append(row)
            writer.flush()
            data = out.getvalue()
        path = f"{c.locations['repair']}/{uuid4().hex}.avro"
        c.origin["objects"]["/" + path.split("://", 1)[1]] = data
        return path, len(data)

    bad_headers = {
        "v1_positive": {"format-version": b"1"},
        "delete_header": {"content": b"deletes"},
        "unknown_header": {"content": b"unknown"},
        "missing_header": {"content": None},
        "wrong_spec": {"partition-spec-id": b"42"},
        "nonempty_spec": {"partition-spec": b'[{"source-id":1,"field-id":1000,"name":"score","transform":"identity"}]'},
    }
    list_defects = ("missing_list_content", "long_content", "min_sequence_number", "sequence_number")
    for damage in (*list_defects, "inherited", "missing_file_content", "manifest", "data", "retained",
                   "delete_content", "unknown_content",
                   "minimum", "added_id", *bad_headers):
        def mutate(rows, damage=damage):
            if damage == "inherited":
                # Every entry inherits sequence numbers from its manifest.
                # The list is internally plausible but disagrees with history.
                def inherit(records):
                    records[0].update(sequence_number=None, file_sequence_number=None)
                for row in rows:
                    row.update(sequence_number=1, min_sequence_number=1)
                    row["manifest_path"], row["manifest_length"] = alter_avro(row["manifest_path"], inherit)
                return
            if damage in list_defects:
                if damage == "sequence_number":
                    for row in rows:
                        row["min_sequence_number"] = 0
                if damage == "long_content":
                    rows[0]["content"] = 1
                return
            if damage in ("delete_content", "unknown_content"):
                rows[0]["content"] = 1 if damage == "delete_content" else 4
                return
            if damage == "manifest":
                rows[0]["sequence_number"] = 8888
                return
            entry = rows[-1] if damage == "retained" else rows[0]
            edits = {"minimum": {"sequence_number": 0}, "added_id": {"snapshot_id": 99999},
                     "data": {"sequence_number": 9999}, "retained": {"sequence_number": 9999}}
            entry["manifest_path"], entry["manifest_length"] = alter_avro(
                entry["manifest_path"], lambda records: records[0].update(edits.get(damage, {})),
                bad_headers.get(damage), damage if damage == "missing_file_content" else None)

        md = json.loads(original["metadata"])
        head = md["snapshots"][-1]
        head["manifest-list"], _ = alter_avro(
            head["manifest-list"], mutate, {"format-version": b"2"},
            damage if damage in list_defects else None)
        state["metadata"] = json.dumps(md).encode()
        catalog_target(128)
        c.resets()
        for mode in ("dry_run => true", "exact => true", "dry_run => false"):
            expect_error(c.db, replace(source).replace("dry_run => false", mode), "40001")
        assert not c.origin["posts"] and not c.origin["puts"]
        state.update(original)

    # The final catalog load can disagree with its stored object, or
    # agree with a new object that silently redefines an existing ID.
    for mutation in ("manifest-list", "sequence", "field", "partition"):
        damaged = json.loads(state["metadata"])
        if mutation == "manifest-list":
            damaged["snapshots"][-1]["manifest-list"] = damaged["snapshots"][0]["manifest-list"]
        elif mutation == "sequence":
            damaged["snapshots"][-1]["sequence-number"] = 0
        elif mutation == "field":
            damaged["schemas"][0]["fields"][0]["id"] = 3
        else:
            damaged["partition-specs"][0]["fields"] = [
                {"source-id": 1, "field-id": 1000, "name": "score", "transform": "identity"}]
        alternate = f"{c.locations['repair']}/{uuid4().hex}.json"
        changed = json.dumps(damaged).encode()
        c.origin["objects"]["/" + alternate.split("://", 1)[1]] = changed

        class FinalRefresh(dict):
            def __getitem__(self, key):
                if c.origin["loads"] == ["repair"] * 3:
                    if key == "pointer":
                        return alternate
                    if key == "metadata" and mutation != "manifest-list":
                        return changed
                return super().__getitem__(key)

        c.resets()
        c.origin["state"]["repair"] = FinalRefresh(state)
        try:
            expect_error(c.db, replace(source), "40001")
            assert c.origin["loads"] == ["repair"] * 3 and not c.origin["posts"]
        finally:
            c.origin["state"]["repair"] = state

    c.resets()
    hooks = c.origin["hooks"]
    hooks["move_main_before"] = {"repair": 987654}
    expect_error(c.db, replace(source), "40001")
    assert len(c.snapshot_posts("repair")) == 1
    assert committed_rows(c.db, "repair_input") == before
    c.resets()
    # The conflict hook only advances inline metadata. Publish its new
    # metadata object as well before starting a fresh writer session.
    catalog_target(128)
    if not stock:
        c.sql(f"CREATE TABLE repair_stage(score bigint, label text) USING lakehouse "
              f"WITH(write_mode='staged'); SELECT lakehouse.attach_table("
              f"'repair_stage','{c.db}.repair','fdwcat'); SELECT lakehouse.adopt_base('repair_stage')")
        base = ("SELECT base_snapshot_id FROM lakehouse.managed_tables "
                "WHERE relid='repair_stage'::regclass")
        staged_replay = replace(987654).replace("'repair_input'", "'repair_stage'")
        assert c.sql(base) == "987654"
        assert committed_rows(c.db, "repair_stage") == before
    # Simulate a metadata-only policy change on the fresh base.
    retention = {"min-snapshots-to-keep": 250, "max-snapshot-age-ms": 2592000000}
    fresh = json.loads(state["metadata"])
    fresh["refs"]["main"].update(retention)
    state["metadata"] = json.dumps(fresh).encode()
    catalog_target(128)
    hooks["drop_reply"] = {"repair"}
    expect_error(c.db, replace(987654), "40003")
    del hooks["drop_reply"]
    [request] = c.snapshot_posts("repair")
    [ref] = [u for u in request["updates"] if u["action"] == "set-snapshot-ref"]
    assert ref["ref-name"] == "main" and retention.items() <= ref.items(), ref
    kinds = {r["type"] for r in request["requirements"]}
    assert {"assert-table-uuid", "assert-ref-snapshot-id", "assert-current-schema-id",
            "assert-default-spec-id"} <= kinds, kinds
    c.resets()
    duplicate_inline_head(987654)
    # Reconciliation must check the actual manifests and metrics even
    # when inline metadata and its object agree about the damaged child.
    original = state["metadata"]
    # After validating the first child view, do not accept the same ID
    # with different contents on the final lookup.
    md = json.loads(original)
    md["snapshots"][-1]["timestamp-ms"] += 1
    alternate = f"{c.locations['repair']}/{uuid4().hex}.json"
    changed = json.dumps(md).encode()
    c.origin["objects"]["/" + alternate.split("://", 1)[1]] = changed
    mutation = "timestamp"
    c.resets()
    c.origin["state"]["repair"] = FinalRefresh(state)
    try:
        expect_error(c.db, replace(987654), "40001")
        assert c.origin["loads"] == ["repair"] * 3 and not c.origin["posts"]
    finally:
        c.origin["state"]["repair"] = state

    for field in ("manifest-list", "sequence-number", "schema-id", "last-sequence-number",
                  "deleted-data-files", "added-files-size", "duplicate-schema", "duplicate-spec",
                  "content", "added_files_count", "added_snapshot_id", "identifier-field-ids", "write-default",
                  "pgdatalake.rewrite-outputs-sha256"):
        md = json.loads(original)
        child = md["snapshots"][-1]
        if field == "manifest-list":
            child[field] = md["snapshots"][0][field]
        elif field in ("content", "added_files_count", "added_snapshot_id"):
            def corrupt_list(rows, field=field):
                added = next(row for row in rows if row["added_files_count"])
                added[field] = {"content": 1, "added_files_count": 0, "added_snapshot_id": 987654}[field]
            child["manifest-list"], _ = alter_avro(child["manifest-list"], corrupt_list)
        elif field == "identifier-field-ids":
            md["schemas"][0][field] = []
        elif field == "write-default":
            md["schemas"][0]["fields"][1][field] = "different"
        elif field == "duplicate-schema":
            md["schemas"].append(md["schemas"][0])
        elif field == "duplicate-spec":
            md["partition-specs"].append(md["partition-specs"][0])
        elif field == "sequence-number":
            child[field] = 0
        elif field == "schema-id":
            child[field] += 1
        elif field == "last-sequence-number":
            md[field] = 1
        else:
            child["summary"][field] = "500"
        state["metadata"] = json.dumps(md).encode()
        catalog_target(128)
        expect_error(c.db, replace(987654), "40001")
        if not stock:
            expect_error(c.db, staged_replay, "40001")
            assert c.sql(base) == "987654"
            assert committed_rows(c.db, "repair_stage") == before
        assert not c.origin["posts"] and not c.origin["puts"]
    state["metadata"] = original
    # An explicit target wins before clamping the 64 MiB group, even
    # when a lower-priority property changes across lost-reply recovery.
    catalog_target(32)
    receipt = json.loads(c.sql(replace(987654)))
    assert (receipt["status"], receipt["files_in"], receipt["files_out"]) == ("replayed", 3, 1)
    if not stock:
        assert json.loads(c.sql(staged_replay)) == receipt
        assert c.sql(base) == str(receipt["new_snapshot"])
        assert committed_rows(c.db, "repair_stage") == before
    assert not c.origin["posts"] and not c.origin["puts"]
    catalog_target(1)
    assert json.loads(c.sql(replace(987654))) == receipt
    c.sql("ALTER FOREIGN TABLE repair_input OPTIONS (ADD target_file_size '32MB')")
    assert json.loads(c.sql(replace(987654))) == receipt
    assert not c.origin["posts"] and not c.origin["puts"]
    # Model a legacy relation with an invalid lower-priority target.
    c.sql("""ALTER FOREIGN DATA WRAPPER lakehouse_fdw NO VALIDATOR;
             ALTER FOREIGN TABLE repair_input OPTIONS (SET target_file_size '1MB');
             ALTER FOREIGN DATA WRAPPER lakehouse_fdw VALIDATOR lakehouse.lakehouse_fdw_validator;""")
    assert json.loads(c.sql(replace(987654))) == receipt
    expect_error(c.db, replace(987654).replace("target_size => '128MB', ", ""), "22023")
    assert not c.origin["posts"] and not c.origin["puts"]
    c.sql("ALTER FOREIGN TABLE repair_input OPTIONS (SET target_file_size '32MB')")
    assert c.sql(inventory) == keep
    assert committed_rows(c.db, "repair_input") == before
    # Each input was a one-row append. The new list must report the
    # deletion locally, without charging the whole repair to each manifest.
    md = json.loads(c.origin["state"]["repair"]["metadata"])
    child = next(s for s in md["snapshots"] if s["snapshot-id"] == receipt["new_snapshot"])
    objects = c.origin["objects"]
    listing = avro_records(objects["/" + child["manifest-list"].split("://", 1)[1]])
    [added] = [m for m in listing if m["added_snapshot_id"] == child["snapshot-id"]
               and m["added_files_count"]]
    [new] = avro_records(objects["/" + added["manifest_path"].split("://", 1)[1]])
    assert new["file_sequence_number"] == child["sequence-number"], new
    changed = [m for m in listing if m["deleted_files_count"]]
    assert len(changed) == 3, changed
    for manifest in [added, *changed]:
        blob = objects["/" + manifest["manifest_path"].split("://", 1)[1]]
        with DataFileReader(BytesIO(blob), DatumReader()) as reader:
            meta = reader.meta
            assert meta["format-version"] == b"2" and meta["content"] == b"data"
            assert json.loads(meta["partition-spec"]) == []
            assert int(meta["partition-spec-id"]) == manifest["partition_spec_id"]
            schema = json.loads(meta["schema"])
            assert schema["schema-id"] == int(meta["schema-id"]) == child["schema-id"]
            assert schema["identifier-field-ids"] == [2]
            assert schema["fields"][1]["write-default"] == "initial"
            actual = [(f["id"], f["name"], f["type"], f["required"]) for f in schema["fields"]]
            assert actual == [(f["id"], f["name"], f["type"], f["required"])
                              for f in md["schemas"][0]["fields"]]
    for m in changed:
        assert m["added_snapshot_id"] == child["snapshot-id"], m
        assert m["sequence_number"] == child["sequence-number"], m
        assert m["deleted_rows_count"] == m["deleted_files_count"] == 1, m
        [removed] = avro_records(objects["/" + m["manifest_path"].split("://", 1)[1]])
        assert removed["status"] == 2 and removed["snapshot_id"] == child["snapshot-id"], removed
        assert removed["file_sequence_number"] < m["sequence_number"], removed
    c.report(case="repair-conflict-and-unknown-replay")


def encoded_rows(c, stock):
    """UTF8 bytes determine admission and output even on a LATIN1 server."""
    paths = ["ev_b"]
    if not stock:
        for mode in ("staged", "cow"):
            c.sql(f"CREATE TABLE enc_{mode}(obsolete text, score bigint, label text) USING lakehouse "
                  f"WITH(write_mode='{mode}'); ALTER TABLE enc_{mode} DROP COLUMN obsolete; "
                  f"SELECT lakehouse.attach_table('enc_{mode}', '{c.db}.eventsb', 'fdwcat')")
            paths.append("enc_" + mode)
        expect_error(c.db, "INSERT INTO enc_staged VALUES (111,repeat(chr(233),67108864))",
                     "54000", "writer admission limit")
    sizes = []
    for key, name in enumerate(paths, 111):
        c.resets()
        c.sql(f"INSERT INTO {name} VALUES ({key},chr(233))")
        assert c.sql(f"SELECT count(*) FROM {name} WHERE score={key} "
                     "AND label=chr(233) AND length(label)=1") == "1", name
        if name == "ev_b":
            # This empty table started with Iceberg's legacy -1 sentinel.
            [request] = c.snapshot_posts("eventsb")
            [ref] = [r for r in request["requirements"] if r["type"] == "assert-ref-snapshot-id"]
            assert ref["ref"] == "main" and ref["snapshot-id"] is None, ref
            [snap] = [u["snapshot"] for u in request["updates"] if u["action"] == "add-snapshot"]
            assert snap.get("parent-snapshot-id") is None, snap
        if name == "enc_staged":
            assert c.sql("SELECT lakehouse.publish_staged('enc_staged')") == "1"
        [(path, rows)] = data_files(c.origin, c.locations["eventsb"])
        assert rows == [(key, "é")], rows
        sizes.append(len(c.origin["objects"][path]))
    assert len(set(sizes)) == 1, sizes
    if not stock:
        c.resets()
        c.sql("UPDATE enc_cow SET score=114 WHERE score=113")
        assert c.sql("SELECT count(*) FROM enc_cow WHERE label=chr(233)") == "3"
        assert c.sql("SELECT count(*) FROM ev_b WHERE label=chr(233)") == "3"
        files = data_files(c.origin, c.locations["eventsb"])
        assert [row for _, rows in files for row in rows] == [(114, "é")], files
    c.report(case="b15-latin1", sizes=sizes)


def float_roundtrip(c):
    """The session display precision cannot change heap bits on either side of publish."""
    import struct

    c.sql(f"""CREATE TABLE floats(score bigint, f float8, r float4) USING lakehouse
             WITH(write_mode='staged');
             SELECT lakehouse.attach_table('floats', '{c.db}.float_bits', 'fdwcat');
             CREATE TABLE oracle(score bigint, f float8, r float4);
             INSERT INTO oracle SELECT g, sin(g::float8), sin(g::float8)::float4
             FROM generate_series(1,1000) g;
             INSERT INTO oracle VALUES (1001,'1.7976931348623157e308','3.4028235e38'),
                (1002,'-0','-0'),(1003,'5e-324','1e-45');
             SET extra_float_digits=0;
             INSERT INTO floats SELECT * FROM oracle;""")
    bits = "SELECT score,encode(float8send(f),'hex'),encode(float4send(r),'hex') FROM {} ORDER BY score"
    expected = c.sql(bits.format("oracle"))
    assert c.sql(bits.format("floats")) == expected
    assert c.sql("SELECT lakehouse.publish_staged('floats')") == "1"
    assert c.sql(bits.format("floats")) == expected
    [path] = referenced_data_files(c.origin, "float_bits")
    rows = pq.read_table(io.BytesIO(c.origin["objects"][path])).to_pylist()
    actual = [f"{row['score']}|{struct.pack('>d', row['f']).hex()}|{struct.pack('>f', row['r']).hex()}"
              for row in sorted(rows, key=lambda r: r["score"])]
    assert actual == expected.splitlines()
    c.report(case="float-bits", rows=len(actual))


def nonfinite_staged(c):
    # A local commit must never persist a token that cannot be published.
    c.resets()
    for typ, vals in (("numeric(8,2)", ["NaN"]), ("float4", ["Infinity", "-Infinity"]),
                      ("float8", ["Infinity", "-Infinity"])):
        name = "nf_" + typ.split("(")[0]
        c.sql(f"CREATE TABLE {name}(score bigint, f {typ}) USING lakehouse "
              f"WITH(write_mode='staged'); SELECT lakehouse.attach_table("
              f"'{name}', '{c.db}.events_nan', 'fdwcat')")
        for value in vals:
            expect_error(c.db, f"INSERT INTO {name} VALUES (1,'{value}')", "0A000", "finite")
        assert c.sql("SELECT count(*) FROM lakehouse.lakehouse_delta_segments "
                     f"WHERE relid='{name}'::regclass") == "0"
    assert not c.origin["puts"] and not c.origin["posts"]
    c.report(case="staged-nonfinite")


def ambiguous_write_head(c):
    # A last-wins history and a first-match lookup disagree on this input.
    state = c.origin["state"]["events"]
    md = json.loads(state["metadata"])
    md["snapshots"].append(dict(md["snapshots"][0], **{"manifest-list": "unused.avro"}))
    state["metadata"] = json.dumps(md).encode()
    c.origin["objects"]["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]
    c.resets()
    expect_error(c.db, "INSERT INTO ev VALUES (1, 'ambiguous')", "08000")
    assert not c.origin["puts"] and not c.origin["posts"]
    c.report(case="ambiguous-write-head")


def cow_restored_sibling(c):
    # Model an old writer whose manifest stored file ordinals. The first
    # entry restores a previously deleted path, the second is its sibling.
    from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro

    c.sql("CREATE TABLE restored(score bigint,label text) USING lakehouse WITH(write_mode=cow); "
          f"SELECT lakehouse.attach_table('restored','{c.db}.restored','fdwcat'); "
          "CREATE FOREIGN TABLE restored_append(score bigint,label text) SERVER fdwcat "
          f"OPTIONS (table '{c.db}.restored', writable 'true')")
    c.sql("SET lakehouse.direct_stage_max_size=0; BEGIN; "
          "INSERT INTO restored_append VALUES (1,'a'); SAVEPOINT b; "
          "INSERT INTO restored_append VALUES (3,'c'); RELEASE b; COMMIT")
    c.sql("DELETE FROM restored WHERE score=1")
    c.sql("SET lakehouse.direct_stage_max_size=0; BEGIN; "
          "INSERT INTO restored_append VALUES (1,'a'); SAVEPOINT b; "
          "INSERT INTO restored_append VALUES (2,'b'); RELEASE b; COMMIT")

    def key(uri):
        return "/" + uri.split("://", 1)[1]

    objects = c.origin["objects"]
    listing = json.loads(c.origin["state"]["restored"]["metadata"])["snapshots"][-1]["manifest-list"]
    manifests = avro_records(objects[key(listing)])
    removed, added = manifests
    [old] = [e for e in avro_records(objects[key(removed["manifest_path"])]) if e["status"] == 2]
    entries = avro_records(objects[key(added["manifest_path"])])
    entries[0]["data_file"]["file_path"] = old["data_file"]["file_path"]
    for ordinal, entry in enumerate(entries):
        entry["file_sequence_number"] = ordinal
        entry["data_file"] = {field: entry["data_file"][field] for field in
                              ("content", "file_path", "file_format", "partition",
                               "record_count", "file_size_in_bytes", "equality_ids")}
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "restored.avro"
        write_avro(path, MANIFEST_SCHEMA, {"format-version": "2"}, entries)
        objects[key(added["manifest_path"])] = path.read_bytes()
        added["manifest_length"] = path.stat().st_size
        for manifest in manifests:
            manifest.pop("partitions", None)
            manifest.pop("key_metadata", None)
        path = Path(tmp) / "list.avro"
        write_avro(path, MANIFEST_LIST_SCHEMA, {"format-version": "2"}, manifests)
        objects[key(listing)] = path.read_bytes()
    scan = "SELECT array_agg(score ORDER BY score) FROM restored"
    count = "SELECT count(*) FROM lakehouse.data_files('restored')"
    assert c.sql(scan) == "{1,2,3}" and c.sql(count) == "3"
    c.sql("DELETE FROM restored WHERE score=2")
    assert c.sql(scan) == "{1,3}" and c.sql(count) == "2"
    c.report(case="cow-restored-sibling")


def cow_repeat(c):
    # Force two files in one manifest. Removing the last live file from
    # that manifest must not bring the previously removed one back.
    c.sql("CREATE TABLE cow_repeat(score bigint,label text) USING lakehouse "
          "WITH(write_mode=cow,target_file_size='32MB',parquet_compression=uncompressed,"
          "parquet_row_group_rows=1); "
          f"SELECT lakehouse.attach_table('cow_repeat','{c.db}.cow_repeat','fdwcat')")
    c.sql("INSERT INTO cow_repeat SELECT i, repeat(i::text,17*1024*1024) "
          "FROM generate_series(1,3) i")
    assert c.sql("SELECT count(*) FROM lakehouse.data_files('cow_repeat')") == "2"
    for key, expected in [(1, "{2,3}"), (3, "{2}")]:
        c.sql(f"DELETE FROM cow_repeat WHERE score={key}")
        actual = c.sql("SELECT array_agg(score ORDER BY score) FROM cow_repeat")
        assert actual == expected, (key, actual)
    c.report(case="cow-two-deletes")


def b16_policy_rollback(c, stock):
    # A released child belongs to the aborted subtree. Neither its destination
    # nor its encoding policy may survive to the next INSERT.
    cases = [("ev_b", 0), ("ev_b", 262144)]
    if not stock:
        for mode in ("cow", "staged"):
            name = f"rollback_{mode}"
            c.sql(f"CREATE TABLE {name}(score bigint,label text) USING lakehouse "
                  f"WITH(write_mode='{mode}')")
            cases.append((name, 0))
    for name, limit in cases:
        c.resets()
        if name == "ev_b":
            ddl = f"""ALTER FOREIGN TABLE ev_b OPTIONS (SET "table" '{c.db}.events',
                      ADD parquet_compression 'uncompressed', ADD parquet_row_group_rows '1')"""
            attach = ""
        else:
            # A preloaded DDL guard forbids changing a fixed identity.
            # Roll back the first attachment along with its policy, then
            # attach the previously unattached relation to the real target.
            ddl = (f"ALTER TABLE {name} SET (parquet_compression=uncompressed, "
                   f"parquet_row_group_rows=1); SELECT lakehouse.attach_table("
                   f"'{name}', '{c.db}.events', 'fdwcat')")
            attach = f"SELECT lakehouse.attach_table('{name}', '{c.db}.eventsb', 'fdwcat'); "
        c.sql(f"SET lakehouse.direct_stage_max_size = {limit}; BEGIN; SAVEPOINT s; "
              f"{ddl}; SAVEPOINT child; INSERT INTO {name} VALUES (15,'one'); "
              f"RELEASE child; ROLLBACK TO s; RELEASE s; {attach}INSERT INTO {name} "
              "VALUES (16,'two'),(17,'three'); COMMIT; RESET lakehouse.direct_stage_max_size")
        if name == "rollback_staged":
            assert c.sql(f"SELECT lakehouse.publish_staged('{name}')") == "1"
        assert not c.snapshot_posts("events"), (name, limit, "aborted destination")
        assert len(c.snapshot_posts("eventsb")) == 1, (name, limit)
        [(path, rows)] = data_files(c.origin, c.locations["eventsb"])
        assert rows == [(16, "two"), (17, "three")], rows
        footer = pq.read_metadata(io.BytesIO(c.origin["objects"][path]))
        actual = footer.num_row_groups, footer.row_group(0).column(0).compression
        assert actual == (1, "ZSTD"), (name, limit, actual)
    c.report(case="b16-policy-rollback", paths=cases)


def one_snapshot(c, stock):
    """A statement reads one snapshot of a table, whether its scans share or
    not. Another session commits a row before the second answer of the catalog,
    or else before the first data file is read."""
    c.sql("CREATE FOREIGN TABLE one_far (score bigint, label text) SERVER fdwcat "
          f"OPTIONS (table '{c.db}.one_answer', writable 'true'); "
          "INSERT INTO one_far SELECT g, 'x' FROM generate_series(1, 10) g")
    faces = ["one_far"]
    if not stock:
        c.sql("CREATE TABLE one_cow (score bigint, label text) USING lakehouse WITH (write_mode = 'cow'); "
              f"SELECT lakehouse.attach_table('one_cow', '{c.db}.one_answer', 'fdwcat')")
        faces.append("one_cow")
    hooks, rows, found = c.origin["hooks"], 10, {}
    for face in faces:
        c.sql(f"CREATE FUNCTION {face}_rows() RETURNS bigint LANGUAGE plpgsql VOLATILE AS "
              f"$$ BEGIN RETURN (SELECT count(score) FROM {face}); END $$")
        first = f"(SELECT count(score) FROM {face})"
        again = f"(SELECT count(score) FROM {face} WHERE label <> 'none')"
        serial = "SET max_parallel_workers_per_gather = 0; "
        workers = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; "
                   "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; ")
        unmatched = (f"SELECT count(*) FROM {face} a FULL JOIN {face} b ON a.score = b.score "
                     "WHERE a.score IS NULL OR b.score IS NULL")
        # name: (statement, its counts beyond the rows before the commit)
        cases = {
            "two scans": (serial + f"SELECT {first}, {again}", (0, 0)),
            "two scans, workers": (workers + f"SELECT {first}, {again}", (0, 0)),
            "self-join": (serial + unmatched, None),
            "self-join, workers": (workers + unmatched, None),
            "cursor": (serial + f"BEGIN; DECLARE two CURSOR FOR SELECT {first} UNION ALL SELECT {again}; "
                       "FETCH 1 FROM two; FETCH 1 FROM two; COMMIT", (0, 0)),
            # a statement inside the function asks for itself
            "function": (serial + f"SELECT {first}, {face}_rows()", (0, 1)),
            "next statement": (serial + f"SELECT {first}; SELECT {again}", (0, 1)),
            # what a statement kept ends with it when it fails in a subtransaction
            "after an error": (serial + f"BEGIN; DO $$ BEGIN PERFORM count(score) / 0 FROM {face}; "
                               "EXCEPTION WHEN division_by_zero THEN NULL; END $$; "
                               f"SELECT {first}; COMMIT", (1,)),
        }
        for name in ("two scans, workers", "self-join, workers"):
            plan = c.sql(workers + "EXPLAIN (COSTS OFF) " + cases[name][0].removeprefix(workers))
            assert "Gather" in plan, (face, name, plan)
        for name, (statement, beyond) in cases.items():
            for scope in ("statement", "off"):
                def commit():
                    hooks.pop("before_load", None)
                    hooks.pop("before_data", None)
                    c.sql(f"INSERT INTO one_far VALUES ({1000 + rows}, 'late')")

                hooks["before_load"] = lambda: hooks.update(before_load=commit)
                hooks["before_data"] = commit
                got = c.sql(f"SET lakehouse.reuse_scope = {scope}; SET lakehouse.catalog_table_ttl_sec = 0; "
                            "SET lakehouse.stats_source = recorded; " + statement).replace("|", "\n").split()
                assert not hooks.keys() & {"before_load", "before_data"}, ("no commit came between", face, name, scope)
                want = ["0"] if beyond is None else [str(rows + more) for more in beyond]
                if got != want:
                    found[f"{face}, {name}, {scope}"] = (got, want)
                rows += 1
    # Keys with two values, by a self-join and by the group that replaces it.
    # The commit gives one key of the old rows a second value and another key a
    # further row, so reading two snapshots gives neither count.
    rewrites = c.sql("SELECT lakehouse.version() IS NOT NULL; SELECT count(*) FROM pg_settings "
                     "WHERE name = 'lakehouse.grouped_membership'").split()[-1] == "1"
    # table: (keys, rows of each, the modes that group). Auto groups where the
    # self-join would return many pairs.
    for table, (keys, each, grouping) in {"one_pairs": (400, 1, {"force"}), "one_dense": (20, 100, {"auto", "force"})}.items():
        pairs = [f"{table}_far"]
        c.sql(f"CREATE FOREIGN TABLE {table}_far (k bigint, v bigint) SERVER fdwcat OPTIONS (table '{c.db}.{table}', writable 'true'); "
              f"INSERT INTO {table}_far SELECT k, 0 FROM generate_series(1, {keys}) k, generate_series(1, {each}) "
              f"UNION ALL SELECT 1, 1; ANALYZE {table}_far")
        if not stock:
            c.sql(f"CREATE TABLE {table}_cow (k bigint, v bigint) USING lakehouse WITH (write_mode = 'cow'); "
                  f"SELECT lakehouse.attach_table('{table}_cow', '{c.db}.{table}', 'fdwcat'); ANALYZE {table}_cow")
            pairs.append(f"{table}_cow")
        wide, key = each + 1, 2
        for face in pairs:
            query = (f"WITH two AS (SELECT a.k FROM {face} a, {face} b WHERE a.k = b.k AND a.v <> b.v) "
                     f"SELECT count(*) FROM {face} WHERE k IN (SELECT k FROM two) AND k IN (SELECT k FROM two)")
            for mode in ("off", "auto", "force") if rewrites else ("off",):
                for scope in ("statement", "off"):
                    chosen = f"SET lakehouse.grouped_membership = {mode}; " if rewrites else ""
                    setup = ("DO $$ BEGIN PERFORM lakehouse.version(); END $$; SET max_parallel_workers_per_gather = 0; "
                             f"SET lakehouse.stats_source = recorded; SET lakehouse.catalog_table_ttl_sec = 0; {chosen}"
                             f"SET lakehouse.reuse_scope = {scope}; ")
                    plan = c.sql(setup + "EXPLAIN (VERBOSE, COSTS OFF) " + query)
                    assert ("count(DISTINCT" in plan) == (mode in grouping), (face, mode, scope, plan)

                    def widen():
                        hooks.pop("before_load", None)
                        hooks.pop("before_data", None)
                        c.sql(f"INSERT INTO {table}_far VALUES ({key}, 1), (1, {key})")

                    hooks["before_load"] = lambda: hooks.update(before_load=widen)
                    hooks["before_data"] = widen
                    got = c.sql(setup + query)
                    assert not hooks.keys() & {"before_load", "before_data"}, ("no commit came between", face, mode, scope)
                    if got != str(wide):
                        found[f"{face}, {mode}, {scope}"] = (got, wide)
                    wide, key = wide + each + 2, key + 1
                    assert c.sql(setup + query) == str(wide), (face, mode, scope)
    assert not found, found
    if not stock:
        # Commands that a function runs are no part of the statement that
        # called it: each reads the table as it is then.
        c.sql("CREATE FUNCTION two_copies(a text, b text) RETURNS bigint LANGUAGE plpgsql VOLATILE AS "
              "$$ BEGIN EXECUTE format('COPY one_cow TO %L', a); EXECUTE format('COPY one_cow TO %L', b); "
              "RETURN (SELECT count(score) FROM one_cow); END $$; "
              "CREATE FUNCTION late_check(a text, late bigint) RETURNS text LANGUAGE plpgsql VOLATILE AS "
              "$$ BEGIN EXECUTE format('COPY one_cow TO %L', a); "
              "EXECUTE format('ALTER TABLE one_cow ADD CONSTRAINT no_late CHECK (score <> %s)', late); "
              "RETURN 'accepted'; EXCEPTION WHEN check_violation THEN RETURN 'refused'; END $$")
        with TemporaryDirectory() as tmp:
            Path(tmp).chmod(0o777)
            for scope in ("statement", "off"):
                a, b = Path(tmp) / f"{scope}-a", Path(tmp) / f"{scope}-b"
                # while the first COPY reads its data
                hooks["before_data"] = lambda: c.sql(f"INSERT INTO one_far VALUES ({1000 + rows}, 'late')")
                late = c.sql(f"SET lakehouse.reuse_scope = {scope}; "
                             "SET lakehouse.catalog_table_ttl_sec = 0; "
                             f"SELECT two_copies('{a}', '{b}')")
                copied = [len(path.read_text().splitlines()) for path in (a, b)]
                assert copied == [rows, rows + 1] and late == str(rows + 1), (scope, rows, copied, late)
                rows += 1
                # A check sees the row that was committed after the COPY read.
                hooks["before_data"] = lambda: c.sql(f"INSERT INTO one_far VALUES ({1000 + rows}, 'late')")
                assert c.sql(f"SET lakehouse.reuse_scope = {scope}; SET lakehouse.catalog_table_ttl_sec = 0; "
                             f"SELECT late_check('{a}', {1000 + rows})") == "refused", scope
                rows += 1
        for scope in ("statement", "off"):
            out = c.sql(f"SET lakehouse.reuse_scope = {scope}; BEGIN; DECLARE held CURSOR FOR TABLE one_far; "
                         "FETCH 1 FROM held; SAVEPOINT s; DECLARE lost CURSOR FOR TABLE one_far; "
                         "FETCH 1 FROM lost; ROLLBACK TO s; "
                         "SELECT 'open ' || (lakehouse.request_stats() ->> 'read_scopes'); CLOSE held; "
                         "SELECT 'open ' || (lakehouse.request_stats() ->> 'read_scopes'); "
                         "COMMIT")
            live = [line for line in out.splitlines() if line.startswith("open ")]
            assert live == ["open 1", "open 0"], (scope, out)
        # The statement sees what its own transaction wrote.
        for scope in ("statement", "off"):
            assert c.sql(f"SET lakehouse.reuse_scope = {scope}; BEGIN; "
                         "INSERT INTO one_cow VALUES (100, 'own'); "
                         "SELECT (SELECT count(score) FROM one_cow), "
                         "(SELECT count(score) FROM one_cow WHERE label <> 'none'); "
                         "ROLLBACK") == f"{rows + 1}|{rows + 1}", scope
    c.report(case="one-snapshot", faces=faces)


def exercise(db, directory, stock, latin=False, only=None):
    """Run every case, or `only` this one, against a fresh origin."""
    ns_uuid = {"cow_repeat": uuid4(), "repair_binary": uuid4(), "repair": uuid4(), "events": uuid4(), "eventsb": uuid4(), "events_dates": uuid4(),
               "events_nan": uuid4(), "events_wide": uuid4(), "events_many": uuid4(), "events_keys": uuid4(),
               "events_part": uuid4()}
    ns_uuid["restored"] = uuid4()
    ns_uuid["one_answer"] = uuid4()
    ns_uuid["one_pairs"] = uuid4()
    ns_uuid["one_dense"] = uuid4()
    ns_uuid["float_bits"] = uuid4()
    ns_uuid.update({name: uuid4() for name in EVOLVED})
    locations = {name: f"s3://warehouse/{db}{name}" for name in ns_uuid}
    objects = {"/v1/config?warehouse=smoke":
               b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    tables = {}
    for name, uid in ns_uuid.items():
        d = directory / name
        d.mkdir()
        rows = BASE_ROWS if name == "events" else 0
        if rows or name in EVOLVED:
            if rows:
                materialize(d, locations[name], uid, 1, rows)
            else:
                evolved_files(d, locations[name], uid, name)
            for path in d.iterdir():
                objects[f"/{locations[name].split('://', 1)[1]}/{path.name}"] = path.read_bytes()
        else:
            # an empty table: metadata with no snapshot, created by the fixture
            fields = {"float_bits": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "f", "type": "double", "required": False},
                        {"id": 3, "name": "r", "type": "float", "required": False}],
                     "repair_binary": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "label", "type": "binary", "required": False}],
                     "events_dates": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "d", "type": "date", "required": False}],
                     "events_nan": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "f", "type": "double", "required": False}],
                     "events_wide": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "label", "type": "string", "required": False},
                        {"id": 3, "name": "f", "type": "double", "required": False}],
                     "events_keys": [
                        {"id": i, "name": n, "type": "long", "required": False} for i, n in enumerate("kv", 1)],
                     "one_pairs": [
                        {"id": i, "name": n, "type": "long", "required": False} for i, n in enumerate("kv", 1)],
                     "one_dense": [
                        {"id": i, "name": n, "type": "long", "required": False} for i, n in enumerate("kv", 1)],
                     "events_part": [
                        {"id": 1, "name": "score", "type": "long", "required": False},
                        {"id": 2, "name": "label", "type": "string", "required": False}],
                     "events_many": [
                        {"id": i, "name": f"c{i}", "type": "long", "required": False} for i in range(1, 201)]}.get(
                            name, analyze.FIELDS)
            schema = {"type": "struct", "schema-id": 0, "fields": fields}
            if name == "repair":
                schema["identifier-field-ids"] = [2]
                schema["fields"] = [fields[0], dict(fields[1], **{"write-default": "initial"})]
            (d / "metadata.json").write_text(json.dumps({
                "format-version": 2, "table-uuid": str(uid), "location": locations[name],
                "last-sequence-number": 0, "last-updated-ms": 1, "last-column-id": 2,
                "schemas": [schema],
                "current-schema-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
                "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
                "default-sort-order-id": 0, "current-snapshot-id": -1 if latin and name == "eventsb" else None,
                "refs": {},
                "snapshots": [], "snapshot-log": []}))
        pointer = f"{locations[name]}/metadata.json"
        objects["/" + pointer.split("://", 1)[1]] = (d / "metadata.json").read_bytes()
        tables[name] = {"route": f"/v1/enrolled/namespaces/{db}/tables/{name}",
                        "pointer": pointer}
    with write_origin(objects, tables, {}) as origin:
        c = Case(db, origin, locations)
        c.uuid, c.ns = ns_uuid["events"], db
        c.sql(f"""
            CREATE SERVER fdwcat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{origin['url']}', warehouse 'smoke', s3_endpoint '{origin['url']}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fdwcat OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE ev (score bigint, label text) SERVER fdwcat
                OPTIONS (table '{db}.events', writable 'true');
            CREATE FOREIGN TABLE ev_ro (score bigint, label text) SERVER fdwcat
                OPTIONS (table '{db}.events');
            CREATE FOREIGN TABLE ev_old (score bigint, label text) SERVER fdwcat
                OPTIONS (table '{db}.events', snapshot_id '{HEAD}');
            CREATE FOREIGN TABLE ev_b (score bigint, label text) SERVER fdwcat
                OPTIONS (table '{db}.eventsb', writable 'true');
        """)
        assert c.sql("SELECT count(*) FROM ev_old") == str(BASE_ROWS)
        assert c.sql("SELECT count(*) FROM ev_b") == "0"
        if only:
            return only(c)
        if latin:
            return encoded_rows(c, stock)
        c.b_head = None
        f1_f2(c)
        f3_batch(c)
        f4_conflict(c)
        f5_cancel(c)
        f6_permissions(c)
        f7_refusals(c)
        f7_unsupported_table(c, stock)
        f8_lost_reply(c)
        f9_dump(c)
        f10_two_tables(c)
        f10_conflicts(c, stock)
        f11_canary(c)
        f3_rollover(c, stock)
        b_cases(c, stock)
        b10_switch_failure(c)
        b11_switch_first_push(c)
        b12_parent_upload(c)
        b13_commit_cancellation(c, stock)
        b16_policy_rollback(c, stock)
        if not stock:
            cow_repeat(c)
            cow_restored_sibling(c)
            nonfinite_staged(c)
            float_roundtrip(c)
        one_snapshot(c, stock)
        ambiguous_write_head(c)
        repair_commit_fences(c, stock)
        repair_binary(c)
        repair_field_ids(c)
    print("fdw-direct-write: all cases green", flush=True)


LEFT_OUT = ("managed tables: conflicts, cancel at commit, lost replies, repair, refusals, savepoint rollback, "
            "encodings and the one snapshot of a statement run on the fork only")


def main():
    if not __debug__:
        raise RuntimeError("the fixture requires Python assertions")
    stock = "--stock" in sys.argv[1:]
    for encoding in ("UTF8", "LATIN1"):
        run_database(stock, encoding)
    if stock:
        print(json.dumps({"left_out": LEFT_OUT}), flush=True)


def run_database(stock, encoding, only=None):
    db = "fdww_" + uuid4().hex[:10]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING '{encoding}' LOCALE 'C'")
    try:
        sql(db, "CREATE EXTENSION lakehouse")
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory), stock, encoding == "LATIN1", only)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


if __name__ == "__main__":
    main()
