"""Pinned sorted rewrite on the publisher-off Lakekeeper/SeaweedFS smoke stack.

Each file is read back with PyArrow and each manifest with the Avro library, so
no claim about the order rests on the writer that made it.
"""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import random
import runpy
import threading

from avro.datafile import DataFileReader
from avro.io import DatumReader
import pyarrow.fs as fs
import pyarrow.parquet as pq

fixture = runpy.run_path(str(Path(__file__).with_name("rewrite-data-files-check.py")))
sql, catalog, objects, refuse, base = (fixture[k] for k in ("sql", "catalog", "objects", "refuse", "base"))
scratch = fixture["fixture"]["scratch"]

FILES, ROWS, GROUP = 6, 2000, 500
SET = f"SET lakehouse.parquet_row_group_rows = {GROUP}; "
# Descending second key and NULLs last on it: neither is a default.
ORDER = [(1, "asc", "nulls-first"), (2, "desc", "nulls-last")]


def order(keys, order_id=1):
    return {"order-id": order_id, "fields": [
        {"source-id": i, "transform": "identity", "direction": d, "null-order": n} for i, d, n in keys]}


@contextmanager
def remote(tables, name, write_order=order(ORDER)):
    body = {"name": name, "properties": {"format-version": "2"},
            "schema": {"type": "struct", "fields": [
                {"id": 1, "name": "scope", "type": "long", "required": False},
                {"id": 2, "name": "seq", "type": "int", "required": False},
                {"id": 3, "name": "note", "type": "string", "required": False}]}}
    if write_order:
        body["write-order"] = write_order
    catalog("POST", tables, body)
    try:
        yield f"{tables}/{name}"
    finally:
        catalog("DELETE", f"{tables}/{name}?purge=true")


def rows(shape):
    """Signed limits, NULL keys, duplicates and equal keys, in files that all overlap."""
    rng = random.Random(7)
    files = []
    for f in range(FILES):
        part = [(rng.choice([None, -2**63, 2**63 - 1] + list(range(-20, 21)) * 3),
                 rng.choice([None, -2**31, 2**31 - 1] + list(range(-50, 50))),
                 rng.choice([None, "", f"note {n % 90}"])) for n in range(ROWS)]
        files.append(sorted(part, key=rank) if shape == "overlapping" else part)
    return files


def rank(row):
    scope, seq = row[0], row[1]
    return (scope is not None, scope or 0, seq is None, -(seq or 0))


def multiset(found):
    return sorted(found, key=repr)


def insert(name, part):
    literal = lambda v: "NULL" if v is None else f"'{v}'"
    return f"INSERT INTO {name} VALUES " + ",".join(
        "(" + ",".join(map(literal, row)) + ")" for row in part) + ";"


def table_rows(db, name):
    text = sql(db, f"SELECT coalesce(json_agg(json_build_array(scope, seq, note)), '[]') FROM {name}")
    return multiset(tuple(r) for r in json.loads(text))


def call(name, pin, options=""):
    return SET + (f"SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}', {pin}, strategy => 'sort'"
                  f"{', ' if options else ''}{options}) AS r;")


def run(db, *args):
    return json.loads(sql(db, call(*args)))


def head(path):
    return catalog("GET", path)["metadata"]


def version(path):
    # The catalog lists one history in any order. Its location names one version.
    return catalog("GET", path)["metadata-location"]


def commit(path, updates, requirements=()):
    return catalog("POST", path, {"requirements": list(requirements), "updates": updates})


def manifest_files(s3, md, snapshot):
    """Live data files with their status, adding snapshot and claimed order."""
    def avro(uri):
        with s3.open_input_file(uri.removeprefix("s3://")) as f, \
                DataFileReader(io.BytesIO(f.read()), DatumReader()) as reader:
            return list(reader)
    location, = [s["manifest-list"] for s in md["snapshots"] if s["snapshot-id"] == snapshot]
    return {e["data_file"]["file_path"]: e["data_file"] for m in avro(location)
            for e in avro(m["manifest_path"]) if e["status"] != 2}


def check_physical_order(s3, files):
    """The rows of all files, in file order, follow ORDER, and the footers say so."""
    contents = []
    for path in files:
        parquet = pq.ParquetFile(path.removeprefix("s3://"), filesystem=s3)
        for g in range(parquet.metadata.num_row_groups):
            declared = parquet.metadata.row_group(g).sorting_columns
            assert [(parquet.schema_arrow.field(c.column_index).metadata[b"PARQUET:field_id"], c.descending,
                     c.nulls_first) for c in declared] == [(b"1", False, True), (b"2", True, False)], declared
        data = parquet.read().to_pydict()
        contents.append(list(zip(data["scope"], data["seq"], data["note"])))
    contents.sort(key=lambda part: rank(part[0]))
    found = [row for part in contents for row in part]
    ranks = [rank(row) for row in found]
    assert ranks == sorted(ranks)
    return found


def check_sort(db, name, path, expected, s3):
    md, start = head(path), version(path)
    pin = md["current-snapshot-id"]
    old = objects(s3, md["location"])
    sql(db, f"""CREATE FOREIGN TABLE {name}_old(scope bigint, seq integer, note text)
                SERVER fixture OPTIONS (table '{db}.{name}', snapshot_id '{pin}')""")
    # A plan and an exact dry run write nothing.
    plan = run(db, name, pin)
    exact = run(db, name, pin, "exact => true")
    assert (plan["status"], exact["status"]) == ("planned", "exact"), (plan, exact)
    assert plan["operation_id"] == exact["operation_id"] and plan["files_in"] == FILES
    assert objects(s3, md["location"]) == old and version(path) == start
    packed = json.loads(sql(db, SET + fixture["call"](name, pin)))
    assert packed["operation_id"] != plan["operation_id"]
    # The limits of the sort change neither the operation nor its output.
    small = json.loads(sql(db, "SET maintenance_work_mem = '256kB'; " + call(name, pin, "exact => true")))
    assert small == exact, (small, exact)
    # Without room for the runs that this needs, it stops before the first upload.
    refuse(db, "SET maintenance_work_mem = '256kB'; SET temp_file_limit = 0; " + call(name, pin, "dry_run => false"),
           "53400")
    assert objects(s3, md["location"]) == old and version(path) == start

    done = run(db, name, pin, "dry_run => false")
    assert done["status"] == "replaced" and done["bytes_out"] == exact["bytes_out"], done
    after, installed = head(path), version(path)
    new = done["new_snapshot"]
    assert after["current-snapshot-id"] == new
    live = manifest_files(s3, after, new)
    assert len(live) == done["files_out"] and all(f["sort_order_id"] == 1 for f in live.values())
    assert all(f["sort_order_id"] is None for f in manifest_files(s3, after, pin).values())
    found = check_physical_order(s3, live)
    assert multiset(found) == expected and table_rows(db, name) == expected
    # The old cut stays whole and readable.
    assert old.items() <= objects(s3, md["location"]).items() and table_rows(db, f"{name}_old") == expected

    stored = objects(s3, md["location"])
    assert run(db, name, pin, "dry_run => false") == dict(done, status="replayed")
    refuse(db, call(name, pin, "target_size => '64MB', dry_run => false"), "40001")
    # What this operation wrote needs no second pass. The rows say so.
    again = run(db, name, new, "min_input_files => 1, dry_run => false")
    assert again["status"] == "noop" and again["new_snapshot"] is None, again
    assert objects(s3, md["location"]) == stored and version(path) == installed
    return pin, new, done


@contextmanager
def gateway(action):
    """A catalog in front of the catalog. `action(path, forward)` answers a commit."""
    posts = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def forward(self, payload):
            upstream = http.client.HTTPConnection("127.0.0.1", 8181, timeout=20)
            try:
                upstream.request(self.command, self.path, payload, {"Content-Type": "application/json"})
                reply = upstream.getresponse()
                return reply.status, reply.read()
            finally:
                upstream.close()

        def do_GET(self):
            self.answer(*self.forward(None))

        def do_POST(self):
            payload = self.rfile.read(int(self.headers["Content-Length"]))
            posts.append(json.loads(payload))
            self.answer(*action(lambda: self.forward(payload)))

        def answer(self, status, body):
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield server.server_port, posts
        finally:
            server.shutdown()
            worker.join()


def through(db, port, action):
    """Run `action` with the server's catalog at the gateway."""
    move = "ALTER SERVER fixture OPTIONS (SET endpoint 'http://127.0.0.1:{}/catalog')"
    sql(db, move.format(port))
    try:
        action()
    finally:
        sql(db, move.format(8181))


def check_recovery(db, name, path, expected, s3, local_base):
    """A lost reply, a commit that never arrived, and catalogs that move."""
    pin = head(path)["current-snapshot-id"]
    execute = call(name, pin, "dry_run => false")

    # The commit never reaches the catalog. Nothing moved, so a retry is clean.
    with gateway(lambda forward: (503, b"{}")) as (port, posts):
        through(db, port, lambda: refuse(db, execute, "40003"))
        assert len(posts) == 1
        kinds = {r["type"] for r in posts[0]["requirements"]}
        assert {"assert-ref-snapshot-id", "assert-table-uuid", "assert-current-schema-id",
                "assert-default-spec-id", "assert-default-sort-order-id"} <= kinds, kinds
    assert head(path)["current-snapshot-id"] == pin and local_base() in (None, pin)

    # The table's order changes while the commit is on its way.
    def reorder(forward):
        commit(path, [{"action": "add-sort-order", "sort-order": order([(2, "asc", "nulls-first")], 2)},
                      {"action": "set-default-sort-order", "sort-order-id": -1}])
        return forward()
    with gateway(reorder) as (port, posts):
        through(db, port, lambda: refuse(db, execute, "40001"))
        assert len(posts) == 1
    assert head(path)["current-snapshot-id"] == pin and local_base() in (None, pin)
    commit(path, [{"action": "set-default-sort-order", "sort-order-id": 1}])

    # The commit lands and its reply is lost. The retry finds the one child.
    def lose(forward):
        status, _ = forward()
        assert status == 200, status
        return 504, b""
    with gateway(lose) as (port, posts):
        through(db, port, lambda: refuse(db, execute, "40003"))
        assert len(posts) == 1
    # Under another order, even one that cannot be sorted by, the call is stale.
    commit(path, [{"action": "add-sort-order", "sort-order": order([(3, "asc", "nulls-first")], 3)},
                  {"action": "set-default-sort-order", "sort-order-id": -1}])
    refuse(db, execute, "40001")
    commit(path, [{"action": "set-default-sort-order", "sort-order-id": 1}])
    landed, installed = head(path), version(path)
    child = landed["current-snapshot-id"]
    assert child != pin and local_base() in (None, pin)
    replay = json.loads(sql(db, execute))
    assert replay["status"] == "replayed" and replay["new_snapshot"] == child, replay
    assert version(path) == installed and local_base() in (None, child)
    assert table_rows(db, name) == expected
    check_physical_order(s3, manifest_files(s3, landed, child))
    return pin, child


def check_restore(db, name, path, expected, managed):
    """The owner moves main back. No old request may act on the restored table by itself."""
    md = head(path)
    child = md["current-snapshot-id"]
    pin, = [s["parent-snapshot-id"] for s in md["snapshots"] if s["snapshot-id"] == child]
    commit(path, [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": pin}])
    if managed:
        # The local cut still names the child. A rewrite must not guess which side is right.
        refuse(db, call(name, pin, "dry_run => false"), "40001")
        assert head(path)["current-snapshot-id"] == pin and base(db) == child
        assert table_rows(db, name) == expected
        return
    assert table_rows(db, name) == expected
    redone = run(db, name, pin, "dry_run => false")
    assert redone["status"] == "replaced" and redone["new_snapshot"] not in (pin, child)
    assert table_rows(db, name) == expected


def check_large(db, tables, s3):
    """More than one output file, and a row that only the end of a merge meets."""
    settings = "SET lakehouse.parquet_compression = 'uncompressed'; SET maintenance_work_mem = '8MB'; "
    target = "min_input_files => 1, target_size => '32MB', dry_run => false"
    with remote(tables, "large") as path:
        sql(db, f"""CREATE FOREIGN TABLE large(scope bigint, seq integer, note text)
            SERVER fixture OPTIONS (table '{db}.large', writable 'true'); {settings}
            INSERT INTO large SELECT n * 7919 % 1000, n, repeat(md5(n::text), 16)
            FROM generate_series(1, 90000) AS g(n)""")
        whole = """SELECT count(*), sum(scope), sum(seq), sum(hashtextextended(note, seq)::numeric) FROM large"""
        truth, pin = sql(db, whole), head(path)["current-snapshot-id"]
        done = json.loads(sql(db, settings + call("large", pin, target)))
        assert done["status"] == "replaced" and done["files_out"] >= 2, done
        after = head(path)
        live = manifest_files(s3, after, done["new_snapshot"])
        assert len(live) == done["files_out"] and all(f["sort_order_id"] == 1 for f in live.values())
        assert len(check_physical_order(s3, live)) == 90000 and sql(db, whole) == truth
        again = json.loads(sql(db, settings + call("large", done["new_snapshot"], target)))
        assert again["status"] == "noop", again
        # The widest row sorts last. The refusal still comes before any upload.
        sql(db, settings + "INSERT INTO large VALUES (5000, 1, repeat('w', 4400000))")
        pin, stored, start = head(path)["current-snapshot-id"], objects(s3, after["location"]), version(path)
        refuse(db, settings + call("large", pin, target), "53400")
        assert objects(s3, after["location"]) == stored and version(path) == start


def check_refusals(db, tables, expected):
    def foreign(name):
        sql(db, f"""CREATE FOREIGN TABLE {name}(scope bigint, seq integer, note text)
            SERVER fixture OPTIONS (table '{db}.{name}', writable 'true');
            {insert(name, [(3, 1, 'a'), (1, 2, 'b')])}""")
    for name, wanted in (("unset", None), ("text_key", order([(3, "asc", "nulls-first")]))):
        with remote(tables, name, wanted) as path:
            foreign(name)
            pin = head(path)["current-snapshot-id"]
            for options in ("", "min_input_files => 1, dry_run => false"):
                refuse(db, call(name, pin, options), "0A000")
            assert head(path)["current-snapshot-id"] == pin


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with scratch() as (db, tables):
        sql(db, """
            CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        fork = not sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'").endswith("-fdw")
        columns = "(scope bigint, seq integer, note text)"
        for shape in ("overlapping", "shuffled"):
            files = rows(shape)
            expected = multiset(row for part in files for row in part)
            for stage in ("sorted", "recovered"):
                name = f"{shape}_{stage}"
                with remote(tables, name) as path:
                    sql(db, f"""CREATE FOREIGN TABLE {name}{columns}
                        SERVER fixture OPTIONS (table '{db}.{name}', writable 'true')""")
                    sql(db, "\n".join(insert(name, part) for part in files))
                    if stage == "sorted":
                        _, _, done = check_sort(db, name, path, expected, s3)
                        print(f"{shape}: {done['files_in']} files {done['bytes_in']} bytes -> "
                              f"{done['files_out']} files {done['bytes_out']} bytes", flush=True)
                    else:
                        check_recovery(db, name, path, expected, s3, lambda: None)
                        check_restore(db, name, path, expected, False)
        # One file can be worth sorting, although its count stays the same.
        with remote(tables, "single") as path:
            sql(db, f"""CREATE FOREIGN TABLE single{columns}
                SERVER fixture OPTIONS (table '{db}.single', writable 'true'); {insert('single', files[0])}""")
            pin = head(path)["current-snapshot-id"]
            assert run(db, "single", pin)["status"] == "noop"
            done = run(db, "single", pin, "min_input_files => 1, dry_run => false")
            assert (done["status"], done["files_in"], done["files_out"]) == ("replaced", 1, 1), done
            assert table_rows(db, "single") == multiset(files[0])
        check_large(db, tables, s3)
        check_refusals(db, tables, expected)
        if not fork:
            return
        with remote(tables, "managed") as path:
            sql(db, f"""CREATE TABLE managed{columns} USING lakehouse WITH (write_mode=staged);
                SELECT lakehouse.attach_table('managed', '{db}.managed', 'fixture')""")
            for part in files:
                assert sql(db, insert("managed", part) + "SELECT lakehouse.publish_staged('managed');") == "1"
            pin = head(path)["current-snapshot-id"]
            # A governed table stays closed to every strategy, in every mode.
            sql(db, "ALTER TABLE managed ENABLE ROW LEVEL SECURITY")
            for options in ("", "exact => true", "dry_run => false"):
                refuse(db, call("managed", pin, options), "42501")
            assert head(path)["current-snapshot-id"] == pin and base(db) == pin
            sql(db, "ALTER TABLE managed DISABLE ROW LEVEL SECURITY")
            # An unpublished row blocks the rewrite and is not lost.
            sql(db, insert("managed", [(1, 1, "late")]))
            refuse(db, call("managed", pin, "dry_run => false"), "55000")
            assert sql(db, "SELECT lakehouse.publish_staged('managed')") == "1"
            expected = multiset(expected + [(1, 1, "late")])
            check_recovery(db, "managed", path, expected, s3, lambda: base(db))
            check_restore(db, "managed", path, expected, True)
        print("recovery, restore and refusals hold", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    main()
