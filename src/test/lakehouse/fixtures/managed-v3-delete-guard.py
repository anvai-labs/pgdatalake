"""Exercise ordinary bound TableAM DELETE at the v3 admission boundary.

Run with the fork's psql and PG* pointing to a disposable cluster. The
catalog and object fixtures are private loopback endpoints. No Docker or
catalog service is required.
"""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from threading import Thread
from uuid import uuid4

from embedded_reader_fixture import materialize_v3, V3_PARENT, V3_UUID
from publication_fixture import HDR, SEG, sql


@contextmanager
def origins(objects, route, pointer):
    calls = []

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            calls.append((self.command, self.path))
            if self.command in {"POST", "PUT", "DELETE"}:
                self.send_error(405)
                return
            if self.path == route:
                data = json.dumps({"metadata-location": pointer}).encode()
            elif self.path in objects:
                data = objects[self.path]
            else:
                self.send_error(404)
                return
            size = len(data)
            byte_range = self.headers.get("Range")
            if byte_range:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not match or int(match[1]) >= size:
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) + 1, size) if match[2] else size
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{size}")
                data = data[start:end]
            else:
                self.send_response(200)
            self.send_header("ETag", '"fixture"')
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", calls
        finally:
            server.shutdown()
            worker.join()


def exercise(db, reader, directory):
    location = f"s3://warehouse/{db}"
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    materialize_v3(directory, location)
    # Expose only the parent as main, so there are no intervening commits or
    # pre-existing deletes that could independently disqualify managed ancestry.
    metadata = json.loads((directory / "metadata/v3.metadata.json").read_bytes())
    parent, = (s for s in metadata["snapshots"] if s["snapshot-id"] == V3_PARENT)
    metadata.update({
        "current-snapshot-id": V3_PARENT, "last-sequence-number": parent["sequence-number"],
        "last-updated-ms": parent["timestamp-ms"], "snapshots": [parent],
        "snapshot-log": [{"snapshot-id": V3_PARENT, "timestamp-ms": parent["timestamp-ms"]}],
        "refs": {"main": {"type": "branch", "snapshot-id": V3_PARENT}},
    })
    pointer = f"{location}/metadata/parent.metadata.json"
    path = "/" + pointer.removeprefix("s3://")
    objects = {f"/warehouse/{db}/{f.relative_to(directory).as_posix()}": f.read_bytes()
               for f in directory.rglob("*") if f.is_file()}
    objects[path] = json.dumps(metadata).encode()
    binding = uuid4()

    with origins(objects, route, pointer) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse VERSION '1.6';
            ALTER EXTENSION lakehouse UPDATE TO '1.20';
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
                catalog_prefix 'enrolled', s3_region 'us-east-1',
                storage_root '{location}', expected_table_uuid '{V3_UUID}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS (
                s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE published(score bigint) SERVER catalog
                OPTIONS (table '{db}.events', snapshot_id '{V3_PARENT}');
            CREATE SERVER managed_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE TABLE managed(score bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('managed', '{db}.events', 'managed_catalog');
            SELECT lakehouse.enroll_managed_capture_with_anchor('managed', '{db}.events',
                'managed_catalog', '{uuid4()}', '{binding}', '{uuid4()}', '{V3_UUID}',
                '{location}', 0, 0, {V3_PARENT});
            GRANT SELECT, DELETE ON managed TO {reader};
            GRANT USAGE ON SCHEMA lakehouse TO {reader};
            CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;
            CREATE USER MAPPING FOR {reader} SERVER reader OPTIONS (
                purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            SELECT lakehouse.grant_managed_read('{binding}', '{reader}', umid, 'enrolled')
              FROM pg_user_mappings WHERE srvname = 'reader' AND usename = '{reader}';
        """)
        rows = json.loads(sql(db, "SELECT json_agg(score ORDER BY score) FROM published"))
        assert rows == [10, 20, 20, 30], rows
        observations = {}
        statements = (
            ("select", "SELECT score FROM managed"),
            ("delete", """DELETE FROM managed WHERE score = 20 AND ctid::text = (
                          SELECT min(ctid::text) FROM managed WHERE score = 20)"""),
        )
        for name, statement in statements:
            mark = len(calls)
            sql(db, f"SET ROLE {reader}; {statement}", error="0A000")
            assert calls[mark:] == [("GET", route), ("GET", path)], (statement, calls[mark:])
            observations[name] = {"sqlstate": "0A000", "catalog_gets": calls[mark:].count(("GET", route)),
                                  "metadata_gets": calls[mark:].count(("GET", path))}
        assert all(method in {"GET", "HEAD"} for method, _ in calls), calls
        ledger = json.loads(sql(db, f"""
            SELECT json_build_object('segments', (SELECT count(*) FROM {SEG}),
                'claims', (SELECT count(*) FROM {HDR}),
                'attempts', (SELECT count(*) FROM lakehouse.publication_attempts))
        """))
        assert ledger == {"segments": 0, "claims": 0, "attempts": 0}, ledger
        print(json.dumps({"case": "bound-v3-delete-guard", "parent": str(V3_PARENT),
                          "published_rows": rows, "managed": observations,
                          "catalog_posts": calls.count(("POST", route)), **ledger}))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the managed v3 guard requires Python assertions")
    db = "managed_v3_" + uuid4().hex
    reader = db + "_reader"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        sql(db, f"CREATE ROLE {reader}")
        with TemporaryDirectory() as directory:
            exercise(db, reader, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE {db}")
        sql("postgres", f"DROP ROLE IF EXISTS {reader}")
