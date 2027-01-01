"""Governed rewrite of a table with forced row security (module 08-governed-rewrite).

Runs a server of its own against a loopback catalog and store that accept
commits. A heap with the same policies is the reference for every read, and
PyArrow and Avro read the files. Without arguments every case has to pass.
--expect-red names the cases that have to fail, and no other may: that is the
state before the operation exists.
"""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import io
import json
import os
from pathlib import Path
import re
import subprocess
from threading import Lock, Thread
import time
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

from avro.datafile import DataFileReader
from avro.io import DatumReader
import pyarrow as pa
import pyarrow.parquet as pq

from publication_fixture import sql

projection = import_module("managed-projection-check")
cut = import_module("managed-cut-sql-check")
rls = import_module("managed-rls-check")

HEAD = projection.analyze.HEAD
SCOPES, PER_SCOPE = 10, 30
SECRET = "synthetic body"
COLUMNS = "scope bigint, received bigint, seq bigint, body text"
CALL = ("CALL lakehouse.rewrite_governed_table('managed', snapshot_id => {pin}, strategy => '{strategy}', "
        "min_input_files => {files}, receipt => NULL)")


class Commits:
    """The commits that the catalog took, and the requests that could write."""

    def __init__(self):
        self.lock, self.taken, self.writes = Lock(), [], []


def writable(commits):
    """`origins` of the delete guard, with uploads and the commit of a REST catalog."""
    @contextmanager
    def origins(objects, route=None, pointer=None, headers=None, *, responses=None, digests=False):
        entries, files = objects.maps
        calls = []

        def commit(path, body):
            md = json.loads(files[key(json.loads(entries[path])["metadata-location"])])
            for need in body["requirements"]:
                kind = need["type"]
                found = {
                    "assert-table-uuid": lambda: md["table-uuid"] == need["uuid"],
                    "assert-ref-snapshot-id": lambda: md["refs"][need["ref"]]["snapshot-id"] == need["snapshot-id"],
                    "assert-current-schema-id": lambda: md["current-schema-id"] == need["current-schema-id"],
                    "assert-default-spec-id": lambda: md["default-spec-id"] == need["default-spec-id"],
                    "assert-default-sort-order-id":
                        lambda: md["default-sort-order-id"] == need["default-sort-order-id"],
                }[kind]()
                if not found:
                    return 409, {"error": {"message": kind, "type": "CommitFailedException", "code": 409}}
            for update in body["updates"]:
                if update["action"] == "add-snapshot":
                    # Iceberg's own libraries: the first two rules in all versions, the last up to Java 1.10
                    new = update["snapshot"]
                    for stale, broken in (
                            ("number", new["sequence-number"] <= md["last-sequence-number"]),
                            ("id", new["snapshot-id"] in {s["snapshot-id"] for s in md["snapshots"]}),
                            ("time", new["timestamp-ms"] < md["last-updated-ms"] - 60_000)):
                        if broken:
                            return 400, {"error": {"message": stale, "type": "ValidationException", "code": 400}}
                    md["last-updated-ms"] = max(md["last-updated-ms"], new["timestamp-ms"])
                    md["snapshots"].append(update["snapshot"])
                    md["last-sequence-number"] = update["snapshot"]["sequence-number"]
                elif update["action"] == "set-snapshot-ref":
                    md["refs"][update["ref-name"]] = {"type": update["type"], "snapshot-id": update["snapshot-id"]}
                    md["current-snapshot-id"] = update["snapshot-id"]
                else:
                    raise AssertionError(update)
            return 200, place(entries, files, path, md)

        class Origin(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def answer(self, status, data, fields=()):
                self.send_response(status)
                for name, value in fields:
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)

            def serve(self):
                path = unquote(urlsplit(self.path).path)
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                calls.append((self.command, self.path))
                if headers is not None:
                    headers.append((self.command, self.path, self.headers.get("Authorization")))
                with commits.lock:
                    if self.command in ("PUT", "POST", "DELETE"):
                        commits.writes.append((self.command, path))
                    if self.command == "POST" and path in entries:
                        status, reply = commit(path, json.loads(body))
                        if status == 200:
                            commits.taken.append(json.loads(body))
                        return self.answer(status, json.dumps(reply).encode())
                    if self.command == "PUT" and path.startswith("/warehouse/"):
                        files[path] = body
                        return self.answer(200, b"", [("ETag", '"fixture"')])
                    data = objects.get(path) if self.command in ("GET", "HEAD") else None
                if data is None:
                    return self.answer(404, b"")
                fields = [("ETag", '"fixture"'), ("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")]
                wanted = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
                if not wanted:
                    return self.answer(200, data, fields)
                first = int(wanted[1])
                last = min(int(wanted[2] or len(data)), len(data) - 1)
                if first > last:
                    return self.answer(416, b"")
                fields.append(("Content-Range", f"bytes {first}-{last}/{len(data)}"))
                return self.answer(206, data[first:last + 1], fields)

            do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = serve

        with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
            worker = Thread(target=server.serve_forever, args=(0.02,))
            worker.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}", calls
            finally:
                server.shutdown()
                worker.join()
    return origins


def key(location):
    """The store path of an s3:// location: the bucket is the first component."""
    return "/" + location.removeprefix("s3://")


def place(entries, files, route, md):
    """Write `md` under a new name and point the catalog entry at it."""
    location = f"{md['location']}/metadata/v{len(files)}.metadata.json"
    files[key(location)] = json.dumps(md).encode()
    reply = {"metadata-location": location}
    entries[route] = json.dumps(reply).encode()
    return {**reply, "metadata": md}


def avro(data):
    with DataFileReader(io.BytesIO(data), DatumReader()) as records:
        return list(records)


class Table:
    """The enrolled table of one case, its heap twin and its three readers."""

    def __init__(self, db, reader, run, calls, entries, files, commits):
        self.db, self.run, self.calls = db, run, calls
        self.entries, self.files, self.commits = entries, files, commits
        self.route, = entries
        self.binding = sql(db, "SELECT binding_id FROM lakehouse.managed_capture_bindings")
        self.readers = {reader: 3, db + "_other": 7, db + "_nobody": None}
        self.maintainer = db + "_maintainer"
        sql(db, f"""
            CREATE TABLE reference_rows({COLUMNS});
            INSERT INTO reference_rows VALUES {values(row for part in parts() for row in part)};
            CREATE ROLE {self.maintainer} LOGIN;
            GRANT USAGE ON SCHEMA lakehouse TO {self.maintainer};
        """)
        for role in self.readers:
            if role != reader:
                sql(db, f"CREATE ROLE {role}; GRANT USAGE ON SCHEMA lakehouse TO {role}")
                cut.install_reader_grant(db, self.binding, role, "enrolled", server="reader")
            sql(db, f"""GRANT SELECT ON managed, reference_rows TO {role};
                        GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role}""")
        for table in ("managed", "reference_rows"):
            sql(db, f"""ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                        ALTER TABLE {table} FORCE ROW LEVEL SECURITY""")
            for role, scope in self.readers.items():
                if scope is not None:
                    sql(db, f"CREATE POLICY p{scope} ON {table} FOR SELECT TO {role} USING (scope = {scope})")
        sql(db, "ALTER TABLE managed SET (managed_rls=on)")
        md = self.metadata()
        md["sort-orders"].append({"order-id": 1, "fields": [
            {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"},
            {"source-id": 2, "transform": "identity", "direction": "desc", "null-order": "nulls-last"},
            {"source-id": 3, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]})
        md["default-sort-order-id"] = 1
        place(entries, files, self.route, md)

    def metadata(self):
        return json.loads(self.files[key(json.loads(self.entries[self.route])["metadata-location"])])

    def head(self):
        return self.metadata()["current-snapshot-id"]

    def data_files(self):
        md = self.metadata()
        snapshot, = (s for s in md["snapshots"] if s["snapshot-id"] == md["current-snapshot-id"])
        found = []
        for listed in avro(self.files[key(snapshot["manifest-list"])]):
            found += [entry["data_file"] for entry in avro(self.files[key(listed["manifest_path"])])
                      if entry["status"] != 2]
        return found

    def check_reads(self, phase):
        """Every reader gets the rows and the count of the heap."""
        for role, scope in self.readers.items():
            self.run(f"SET ROLE {role}")
            expected = sorted(self.run("SELECT * FROM reference_rows"))
            assert sorted(self.run("SELECT * FROM managed")) == expected, (phase, role)
            assert self.run("SELECT count(*) FROM managed") == [str(len(expected))], (phase, role)
            assert bool(expected) == (scope is not None), (phase, role)

    def origin(self):
        return sql(self.db, "SELECT split_part(o, '=', 2) FROM pg_foreign_server, unnest(srvoptions) o "
                            "WHERE srvname = 'managed_catalog' AND o LIKE 'endpoint=%'")

    def resend(self, body):
        """Send a commit past PostgreSQL. Gives the reason of a refusal, or None."""
        try:
            urlopen(Request(self.origin() + self.route, json.dumps(body).encode(), method="POST"), timeout=5).close()
        except HTTPError as refused:
            return json.loads(refused.read())["error"]["message"]
        return None

    def stage(self):
        rows = values([(s, 9_000 + s, 1, f"{SECRET} staged {s}") for s in range(SCOPES)])
        for table in ("managed", "reference_rows"):
            sql(self.db, f"INSERT INTO {table} VALUES {rows}")

    def segments(self):
        return sql(self.db, """SELECT json_agg(s ORDER BY seg_id) FROM (SELECT seg_id, row_count, published,
            payload_digest FROM lakehouse.lakehouse_delta_segments) s""")

    def option(self, value):
        sql(self.db, f"ALTER TABLE managed SET (governed_rewrite={value})")

    def grant(self, *, purpose="maintain", ttl="15 minutes"):
        server = "maintain_" + purpose
        sql(self.db, f"""
            CREATE SERVER IF NOT EXISTS {server} FOREIGN DATA WRAPPER lakehouse_publication_credentials;
            CREATE USER MAPPING IF NOT EXISTS FOR {self.maintainer} SERVER {server} OPTIONS (
                purpose '{purpose}', token 'fixture-maintain', s3_access_key 'lakehouse-test',
                s3_secret_key 'lakehouse-test-password')""")
        mapping = cut.reader_mapping(self.db, self.maintainer, server)
        sql(self.db, f"""SELECT lakehouse.grant_governed_rewrite('{self.binding}', '{self.maintainer}', {mapping},
                         catalog_prefix => 'enrolled', ttl => interval '{ttl}')""")

    def rewrite(self, strategy="sort", *, pin=None, error=None):
        """The maintainer's call, in a session of its own."""
        statement = CALL.format(pin=pin or self.head(), strategy=strategy, files=2 if strategy == "binpack" else 1)
        found = subprocess.run(
            ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-U", self.maintainer,
             "-d", self.db, "-c", statement], capture_output=True, text=True, timeout=60)
        self.output = found.stdout + found.stderr
        if error is None:
            assert found.returncode == 0, self.output
            return json.loads(found.stdout)
        assert f"ERROR:  {error}:" in found.stderr, (error, self.output)
        return None


def parts():
    """Three files that all hold every scope, in arrival order."""
    files = []
    for f in range(3):
        files.append([(s, 1_000 + 3 * n + f, n % 2, f"{SECRET} {f}-{s}-{n}")
                      for n in range(PER_SCOPE) for s in range(SCOPES)])
    return files


def values(rows):
    return ",".join(f"({a},{b},{c},'{d}')" for a, b, c, d in rows)


def server_setting(value):
    """Set the switch beside the one for protected reads. Only a reload changes it."""
    data = Path(os.environ["PGHOST"], "data")
    gate = data / "gate.conf"
    kept = [line for line in gate.read_text().splitlines() if "governed_rewrite" not in line]
    gate.write_text("\n".join([*kept, f"lakehouse.governed_rewrite = {value}", ""]))
    subprocess.run(["pg_ctl", "-D", data, "reload"], check=True, stdout=subprocess.DEVNULL)
    for _ in range(100):
        if sql("postgres", "LOAD 'lakehouse'; SHOW lakehouse.governed_rewrite") == value:
            return
        time.sleep(.05)
    raise AssertionError("setting reload timed out")


@contextmanager
def table():
    commits, files, entries = Commits(), {}, {}
    rows = parts()
    flat = [pa.array([row[i] for row in rows[0]], type=pa.string() if i == 3 else pa.int64()) for i in range(4)]
    columns = [(name, "string" if name == "body" else "long", flat[i].type, flat[i].to_pylist())
               for i, name in enumerate(("scope", "received", "seq", "body"))]
    with (patch.object(projection.guard, "origins", writable(commits)),
          projection.enrolled(columns=columns, descriptor=COLUMNS, object_store=files,
                              catalog=entries) as (db, reader, run, calls)):
        spread(files, entries, rows, db)
        run("RESET ROLE")
        yield Table(db, reader, run, calls, entries, files, commits)


def spread(files, entries, rows, db):
    """Replace the single file of the shared fixture by one file for each part, in the same snapshot."""
    from tempfile import TemporaryDirectory
    route, = entries
    md = json.loads(files[key(json.loads(entries[route])["metadata-location"])])
    schema = pa.schema([pa.field(f["name"], pa.string() if f["type"] == "string" else pa.int64(),
                                 metadata={"PARQUET:field_id": str(f["id"])}) for f in md["schemas"][0]["fields"]])
    with TemporaryDirectory() as directory:
        root, paths = Path(directory), []
        for n, part in enumerate(rows):
            paths.append(root / f"part-{n}.parquet")
            pq.write_table(pa.Table.from_arrays([pa.array(c, type=t.type) for c, t in zip(zip(*part), schema)],
                                                schema=schema), paths[-1], store_schema=False)
        projection.analyze.write_snapshot(root, md["location"], md["table-uuid"], md["schemas"][0]["fields"],
                                          paths, len(rows[0]))
        files.clear()
        files.update({f"/warehouse/{db}/{path.name}": path.read_bytes() for path in root.iterdir()
                      if path.name != "metadata.json"})
        fresh = json.loads((root / "metadata.json").read_text())
    files[f"/warehouse/{db}/metadata/snap.avro"] = files.pop(f"/warehouse/{db}/snap.avro")
    fresh["snapshots"][0]["manifest-list"] = md["location"] + "/metadata/snap.avro"
    place(entries, files, route, fresh)


def closed_functions():
    """A3. The operations for unprotected tables stay closed."""
    with table() as t:
        t.check_reads("before")
        for call in ("data_files('managed')", "table_health('managed')",
                     *(f"rewrite_data_files('managed', {HEAD}, strategy => '{s}', min_input_files => 2, "
                       "dry_run => false)" for s in ("binpack", "sort", "sort_tiered"))):
            sql(t.db, f"SELECT * FROM lakehouse.{call}", error="42501")
        assert not t.commits.writes, t.commits.writes
        t.check_reads("after")


def unprotected_rewrite(t):
    """Today's rewrite, by an operator with a foreign table over the same files."""
    origin = t.origin()
    t.files["/v1/config"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    sql(t.db, f"""
        CREATE SERVER plain FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{origin}', warehouse 'smoke', s3_endpoint '{origin}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER plain OPTIONS
            (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        CREATE FOREIGN TABLE plain({COLUMNS}) SERVER plain OPTIONS (table '{t.db}.events', writable 'true');
        SELECT * FROM lakehouse.rewrite_data_files('plain', {HEAD}, strategy => 'sort', min_input_files => 1,
                                                   dry_run => false)""")


def unrecorded_replace():
    """A6, first part. A replacement that the ledger does not know is an invalid proof."""
    with table() as t:
        t.check_reads("before")
        unprotected_rewrite(t)                  # a real one, that keeps every row
        assert len(t.commits.taken) == 1 and sum(f["record_count"] for f in t.data_files()) == sum(map(len, parts()))
        t.run(f"SET ROLE {next(iter(t.readers))}")
        t.run("SELECT * FROM managed", "0A000")
        # The catalog takes that request once, also after main went back to the parent. The
        # spec rests on the rule for the number, so each rule is met alone here.
        md = t.metadata()
        md["current-snapshot-id"] = md["refs"]["main"]["snapshot-id"] = HEAD
        place(t.entries, t.files, t.route, md)
        t.check_reads("main went back")
        taken, number, clock = t.commits.taken[0], md["last-sequence-number"], md["last-updated-ms"]
        for reason, change in (
                ("number", {"snapshot-id": 888}),
                ("id", {"sequence-number": number + 1}),
                ("time", {"snapshot-id": 888, "sequence-number": number + 1, "timestamp-ms": clock - 60_001}),
                (None, {"snapshot-id": 888, "sequence-number": number + 1})):
            body = json.loads(json.dumps(taken))
            for update in body["updates"]:
                if update["action"] == "add-snapshot":
                    update["snapshot"].update(change)
                elif "snapshot-id" in change:
                    update["snapshot-id"] = change["snapshot-id"]
            assert t.resend(body) == reason, (reason, change)
        assert t.head() == 888
    with table() as t:
        t.check_reads("before")
        reader = next(iter(t.readers))
        for operation, refused in (("append", False), ("replace", True)):
            md = t.metadata()
            parent = md["snapshots"][0]
            md["snapshots"] = [parent, {**parent, "snapshot-id": 777, "parent-snapshot-id": parent["snapshot-id"],
                                        "sequence-number": 2, "summary": {"operation": operation}}]
            md["last-sequence-number"] = 2
            md["current-snapshot-id"] = md["refs"]["main"]["snapshot-id"] = 777
            place(t.entries, t.files, t.route, md)
            if not refused:
                t.check_reads("unknown append")   # the control: the older pin still serves
                continue
            t.run(f"SET ROLE {reader}")
            for query in ("*", "count(*)"):
                t.calls.clear()
                t.run(f"SELECT {query} FROM managed", "0A000")
                assert not any(path.endswith(".parquet") for _, path in t.calls), t.calls


def missing_control():
    """A1. Each control alone keeps the operation closed, before any request."""
    with table() as t:
        def closed(error="42501"):
            t.calls.clear()
            t.rewrite(error=error)
            assert not t.calls, t.calls
        server_setting("on")
        t.option("on")
        closed()                                # no grant
        t.grant()
        server_setting("off")
        closed("0A000")
        server_setting("on")
        t.option("off")
        closed("0A000")
        t.option("on")
        for purpose in ("read", "send"):        # another credential cannot stand in
            try:
                t.grant(purpose=purpose)
            except RuntimeError as refused:
                assert "42501" in str(refused), refused
            else:
                raise AssertionError(purpose)
        t.grant(ttl="1 second")
        time.sleep(1.2)
        closed()                                # expired
        t.grant()
        sql(t.db, f"SELECT lakehouse.revoke_governed_rewrite('{t.binding}', '{t.maintainer}')")
        closed()                                # revoked
        t.grant()
        sql(t.db, "ALTER TABLE managed NO FORCE ROW LEVEL SECURITY")
        closed("0A000")
        sql(t.db, "ALTER TABLE managed FORCE ROW LEVEL SECURITY")
        assert t.rewrite()["status"] == "replaced"      # the control: all of them open it


def open_all(t):
    server_setting("on")
    t.option("on")
    t.grant()


def silent_receipt():
    """A2. The maintainer learns counts, and has no right on the table."""
    with table() as t:
        open_all(t)
        receipt = t.rewrite()
        assert set(receipt) == {"operation_id", "source_snapshot", "new_snapshot", "files_in", "files_out",
                                "rows", "bytes_in", "bytes_out", "status"}, receipt
        assert receipt["rows"] == sum(map(len, parts())) and receipt["files_in"] == 3, receipt
        outputs = [t.output]
        t.rewrite(pin=HEAD + 1, error="40001")
        outputs.append(t.output)
        for text in outputs:
            assert "s3://" not in text and ".parquet" not in text and SECRET not in text, text
        sql(t.db, f"SET ROLE {t.maintainer}; SELECT * FROM managed", error="42501")
        assert sql(t.db, f"""SELECT bool_or(has_table_privilege('{t.maintainer}', 'managed', p))
            FROM unnest('{{SELECT,INSERT,UPDATE,DELETE}}'::text[]) p""") == "f"


def strategies():
    """A4. Every strategy keeps rows, counts and staged segments, and orders the files."""
    for strategy in ("sort", "sort_tiered", "binpack"):
        with table() as t:
            t.stage()
            t.check_reads("before")
            held = t.segments()
            open_all(t)
            receipt = t.rewrite(strategy)
            assert receipt["status"] == "replaced" and receipt["new_snapshot"] == t.head() != HEAD, receipt
            assert len(t.commits.taken) == 1, t.commits.taken
            assert t.segments() == held
            t.check_reads(strategy)
            live = t.data_files()
            assert sum(f["record_count"] for f in live) == sum(map(len, parts())), live
            for file in live if strategy != "binpack" else ():
                assert file["sort_order_id"] == 1, file
                rows = pq.read_table(io.BytesIO(t.files[key(file["file_path"])])).to_pylist()
                order = [(r["scope"], -r["received"], r["seq"]) for r in rows]
                assert order == sorted(order), file["file_path"]


CASES = {"A1": missing_control, "A2": silent_receipt, "A3": closed_functions, "A4": strategies,
         "A6": unrecorded_replace}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", nargs="*", help=f"of {', '.join(CASES)}; all of them without this")
    parser.add_argument("--expect-red", default="", help="the cases that have to fail, separated by commas")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("the fixture requires Python assertions")
    red = set(filter(None, args.expect_red.split(",")))
    chosen = args.cases or list(CASES)
    assert red <= set(chosen) <= set(CASES), (red, chosen)
    failed = set()
    with rls.cluster() as reload_gate:
        with cut.login("postgres", "postgres") as admin:
            admin("LOAD 'lakehouse'")
            reload_gate(admin, "on")
        for name in chosen:
            try:
                CASES[name]()
                why = None
            except (AssertionError, RuntimeError) as error:
                failed.add(name)
                why = " ".join(str(error).split())[:400]
            print(json.dumps({"case": name, "check": CASES[name].__name__,
                              "result": "pass" if why is None else "expected failure" if name in red else "FAIL",
                              "why": why}), flush=True)
    if failed != red:
        raise SystemExit(f"failed: {sorted(failed)}, expected to fail: {sorted(red)}")
    print(f"governed rewrite: {len(chosen) - len(red)} passed")
    if red:
        print(f"{', '.join(sorted(red))} failed as they must until the operation exists, and are no regression. "
              "See Acceptance in specs/lakehouse/modules/08-governed-rewrite.md")


if __name__ == "__main__":
    main()
