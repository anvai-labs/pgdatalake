#!/usr/bin/env python3
"""lakehouse.orphan_candidates over a loopback catalog and S3 (module retention, step 2).

Run with PG* pointing at a disposable cluster of the fork. The origin answers
the catalog routes, object GETs and one ListObjectsV2 shape; it records every
request, and the fixture requires that none of them writes or deletes.
"""
from datetime import datetime, timezone
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
from xml.sax.saxutils import escape

from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro

BUCKET = "warehouse"
PREFIX = "orphans"
ROOT = f"s3://{BUCKET}/{PREFIX}"
UUID = "0c0f1b6e-55b5-4c53-9d0a-6f7d7f0a3c11"
DATABASE = "orphans_" + uuid4().hex
OLD = datetime(2020, 1, 1, tzinfo=timezone.utc)


def table(tmp):
    """Objects by key under the bucket, each with its last-modified time.

    One snapshot, one manifest with a live file and a tombstone, a metadata
    log of one earlier file. Beside them: an old and a new object that
    nothing references, a version hint, and a sibling prefix.
    """
    schema = {"type": "struct", "schema-id": 0,
              "fields": [{"id": 1, "name": "id", "type": "long", "required": False}]}
    entries = [
        {"status": status, "snapshot_id": 1, "sequence_number": 1, "file_sequence_number": 1,
         "data_file": {"content": 0, "file_path": f"{ROOT}/data/{name}.parquet",
                       "file_format": "PARQUET", "partition": {}, "record_count": 10,
                       "file_size_in_bytes": 4, "equality_ids": None}}
        for status, name in [(1, "live"), (2, "gone")]]
    write_avro(tmp / "m.avro", MANIFEST_SCHEMA,
               {"format-version": "2", "schema": json.dumps(schema), "partition-spec": "[]",
                "partition-spec-id": "0", "content": "data"}, entries)
    write_avro(tmp / "list.avro", MANIFEST_LIST_SCHEMA, {"format-version": "2"}, [{
        "manifest_path": f"{ROOT}/metadata/m.avro",
        "manifest_length": (tmp / "m.avro").stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": 1, "added_files_count": 1, "existing_files_count": 0,
        "deleted_files_count": 1, "added_rows_count": 10, "existing_rows_count": 0,
        "deleted_rows_count": 10}])
    metadata = {
        "format-version": 2, "table-uuid": UUID, "location": ROOT, "schemas": [schema],
        "current-schema-id": 0, "last-sequence-number": 1, "last-updated-ms": 1600000000001,
        "last-column-id": 1, "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0, "last-partition-id": 999, "properties": {},
        "current-snapshot-id": 1,
        "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1600000000001,
                       "schema-id": 0, "manifest-list": f"{ROOT}/metadata/list.avro",
                       "summary": {"operation": "append"}}],
        "metadata-log": [{"timestamp-ms": 1600000000000,
                          "metadata-file": f"{ROOT}/metadata/00000.metadata.json"}],
    }
    now = datetime.now(timezone.utc)
    body = json.dumps(metadata).encode()
    stored = {
        f"{PREFIX}/metadata/00001.metadata.json": body,
        f"{PREFIX}/metadata/00000.metadata.json": b"{}",
        f"{PREFIX}/metadata/list.avro": (tmp / "list.avro").read_bytes(),
        f"{PREFIX}/metadata/m.avro": (tmp / "m.avro").read_bytes(),
        f"{PREFIX}/metadata/version-hint.text": b"1",
        f"{PREFIX}/data/live.parquet": b"live",
        f"{PREFIX}/data/gone.parquet": b"gone",
        # nothing references these two
        f"{PREFIX}/data/abandoned.parquet": b"abandoned",
        f"{PREFIX}/metadata/stale.avro": b"stale!",
        # another table: outside the prefix, never listed
        f"{PREFIX}2/data/other.parquet": b"other",
    }
    objects = {key: (data, OLD) for key, data in stored.items()}
    # an upload that has not committed yet
    objects[f"{PREFIX}/data/uploading.parquet"] = (b"new", now)
    catalog = {
        "/v1/config": b'{"defaults": {}, "overrides": {}}',
        "/v1/namespaces/demo/tables/t": json.dumps({
            "metadata-location": f"{ROOT}/metadata/00001.metadata.json",
            "metadata": metadata}).encode(),
    }
    return objects, catalog


def query(sql, error=None, db=DATABASE):
    sql = sql.replace("orph_owner", DATABASE + "_owner").replace("orph_other", DATABASE + "_other")
    result = subprocess.run(["psql", "-XqAt", "-d", db, "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose"],
                            input=sql, capture_output=True, text=True, timeout=60)
    if error:
        assert result.returncode and error in result.stderr, (sql, result)
    else:
        assert result.returncode == 0, (sql, result.stderr)
    return result.stdout.strip()


def check(url, requests, objects):
    query("CREATE EXTENSION lakehouse")
    assert query("SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'") == "0.8"
    query(f"""
        CREATE ROLE orph_owner;
        CREATE ROLE orph_other;
        CREATE SERVER orph FOREIGN DATA WRAPPER lakehouse_fdw
            OPTIONS (endpoint '{url}', warehouse 'test', s3_endpoint '{url}');
        CREATE USER MAPPING FOR orph_owner SERVER orph OPTIONS
            (token 'owner', s3_access_key 'fixture', s3_secret_key 'fixture');
        CREATE USER MAPPING FOR orph_other SERVER orph OPTIONS
            (token 'owner', s3_access_key 'fixture', s3_secret_key 'fixture');
        GRANT USAGE ON SCHEMA lakehouse TO orph_owner, orph_other;
        GRANT USAGE ON FOREIGN SERVER orph TO orph_owner, orph_other;
        CREATE FOREIGN TABLE orph_fact(id bigint) SERVER orph OPTIONS (table 'demo.t');
        ALTER FOREIGN TABLE orph_fact OWNER TO orph_owner;
        GRANT SELECT ON orph_fact TO orph_other;
    """)
    owner = "SET timezone = 'UTC'; SET ROLE orph_owner; "
    report = "SELECT * FROM lakehouse.orphan_candidates('orph_fact', '1 day') ORDER BY file_path"

    # Not executable until granted, and then only by the table's owner.
    query(owner + report, "42501")
    query("GRANT EXECUTE ON FUNCTION lakehouse.orphan_candidates(regclass,interval,integer) "
          "TO orph_owner, orph_other")
    query("SET ROLE orph_other; " + report, "42501")
    # Bad arguments are refused before any request.
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_fact', '-1 day')", "22023")
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_fact', '1 day', 0)", "22023")
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_fact', NULL)", "22023")
    assert not requests, requests

    # The two old objects nothing references. Not the tombstoned file, the
    # earlier metadata file, the version hint, the new upload or the
    # sibling prefix.
    expected = "\n".join([
        f"{ROOT}/data/abandoned.parquet|9|2020-01-01 00:00:00+00",
        f"{ROOT}/metadata/stale.avro|6|2020-01-01 00:00:00+00",
    ])
    assert query(owner + report) == expected, query(owner + report)
    listings = [r for r in requests if r[2]]
    assert len(listings) == 1 and listings[0][2] == f"{PREFIX}/", listings
    # the table is loaded before the listing and again after it
    loads = [i for i, r in enumerate(requests) if r[1].endswith("/tables/t")]
    at = requests.index(listings[0])
    assert len(loads) == 2 and loads[0] < at < loads[1], requests
    # the manifest list and the manifest are fetched once each
    for name in ("list.avro", "m.avro"):
        assert sum(r[1].endswith("/" + name) for r in requests) == 1, requests

    # With a cutoff in the past of every object, nothing is old enough.
    assert query(owner + "SELECT count(*) FROM lakehouse.orphan_candidates('orph_fact', '100 years')") == "0"
    # With no age at all the new upload is a candidate too: the report says
    # what is unreferenced, and the age is the caller's margin.
    assert query(owner + "SELECT count(*) FROM lakehouse.orphan_candidates('orph_fact', '0')") == "3"

    # More objects than the limit refuse the table: no partial answer.
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_fact', '1 day', 3)", "0A000")
    # A referenced manifest that is absent refuses it too.
    kept = objects.pop(f"{PREFIX}/metadata/m.avro")
    query(owner + report, "58P01")
    objects[f"{PREFIX}/metadata/m.avro"] = kept
    # A key the storage client would spell differently refuses it.
    objects[f"{PREFIX}/data/a%20b.parquet"] = (b"x", OLD)
    query(owner + report, "0A000")
    del objects[f"{PREFIX}/data/a%20b.parquet"]
    assert query(owner + report) == expected

    # The catalog refuses the caller's token.
    query("ALTER USER MAPPING FOR orph_owner SERVER orph OPTIONS (SET token 'wrong')")
    query(owner + report, "08000")
    query("ALTER USER MAPPING FOR orph_owner SERVER orph OPTIONS (SET token 'owner')")

    # A table the catalog does not know.
    query("""CREATE FOREIGN TABLE orph_absent(id bigint) SERVER orph OPTIONS (table 'demo.absent');
             ALTER FOREIGN TABLE orph_absent OWNER TO orph_owner;""")
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_absent')", "42P01")

    # A bound read server is not supported yet.
    query(f"""
        CREATE SERVER orph_bound FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
            endpoint '{url}', warehouse 'test', s3_endpoint '{url}',
            expected_table_uuid '{UUID}', storage_root '{ROOT}',
            catalog_prefix 'p', s3_region 'us-east-1');
        CREATE USER MAPPING FOR orph_owner SERVER orph_bound OPTIONS
            (token 'owner', s3_access_key 'fixture', s3_secret_key 'fixture');
        GRANT USAGE ON FOREIGN SERVER orph_bound TO orph_owner;
        CREATE FOREIGN TABLE orph_bound_fact(id bigint) SERVER orph_bound OPTIONS (table 'demo.t');
        ALTER FOREIGN TABLE orph_bound_fact OWNER TO orph_owner;
    """)
    before = len(requests)
    query(owner + "SELECT * FROM lakehouse.orphan_candidates('orph_bound_fact')", "0A000")
    assert len(requests) == before, requests[before:]

    # Read-only: every request was a GET or a HEAD.
    assert {r[0] for r in requests} <= {"GET", "HEAD"}, requests


def main():
    requests = []
    with TemporaryDirectory() as tmp:
        objects, catalog = table(Path(tmp))

    class Origin(BaseHTTPRequestHandler):
        def send(self, status, data, kind="application/octet-stream"):
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        def respond(self):
            url = urlsplit(self.path)
            params = parse_qs(url.query)
            prefix = params.get("prefix", [""])[0] if "list-type" in params else None
            requests.append((self.command, url.path, prefix))
            if url.path.startswith("/v1/"):
                if self.headers.get("Authorization") != "Bearer owner":
                    self.send_error(403)
                elif url.path in catalog:
                    self.send(200, catalog[url.path], "application/json")
                else:
                    self.send_error(404)
                return
            if prefix is not None:
                assert url.path == f"/{BUCKET}" and "continuation-token" not in params, self.path
                found = "".join(
                    f"<Contents><Key>{escape(key)}</Key>"
                    f"<LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
                    f"<ETag>&quot;{len(data)}&quot;</ETag><Size>{len(data)}</Size>"
                    f"<StorageClass>STANDARD</StorageClass></Contents>"
                    for key, (data, modified) in sorted(objects.items()) if key.startswith(prefix))
                body = ('<?xml version="1.0" encoding="UTF-8"?>'
                        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                        f"<Name>{BUCKET}</Name><Prefix>{escape(prefix)}</Prefix>"
                        f"<KeyCount>{found.count('<Contents>')}</KeyCount><MaxKeys>1000</MaxKeys>"
                        f"<IsTruncated>false</IsTruncated>{found}</ListBucketResult>")
                self.send(200, body.encode(), "application/xml")
                return
            key = url.path.removeprefix(f"/{BUCKET}/")
            if key not in objects:
                self.send_error(404)
                return
            data = objects[key][0]
            if self.headers.get("Range"):
                start, end = self.headers["Range"].removeprefix("bytes=").split("-")
                start, end = int(start), min(len(data), int(end) + 1 if end else len(data))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{len(data)}")
                data = data[start:end]
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                self.send(200, data)

        do_GET = do_HEAD = respond

        def refuse(self):
            requests.append((self.command, urlsplit(self.path).path, None))
            self.send_error(405)

        do_PUT = do_POST = do_DELETE = refuse

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            query(f"CREATE DATABASE {DATABASE}", db="postgres")
            try:
                check(f"http://127.0.0.1:{server.server_port}", requests, objects)
            finally:
                query(f"DROP DATABASE {DATABASE}", db="postgres")
                query("DROP ROLE IF EXISTS orph_owner, orph_other", db="postgres")
        except Exception:
            print(requests)
            raise
        finally:
            server.shutdown()
            thread.join()
    print(json.dumps({"case": "orphan-report", "requests": len(requests)}))


if __name__ == "__main__":
    main()
