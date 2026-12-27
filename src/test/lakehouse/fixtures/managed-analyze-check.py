#!/usr/bin/env python3
"""Multi-file managed ANALYZE convergence and IMPORT FOREIGN SCHEMA receipt.

Spec 22 Slice 1/2.  A cow managed table with several Iceberg files is
ANALYZED repeatedly: pg_class.reltuples must converge (never inflate
geometrically, never collapse to one file), the synthetic block universe
must stay bounded, and the hollow relfile must not grow past the cap.  The
same fake REST origin then serves listTables/loadTable so IMPORT FOREIGN
SCHEMA's happy path (record parsing, type mapping, NOT NULL, EXCEPT and
the _N collision NOTICE) is observed end to end.

Run with PG* and psql pointing to a disposable fork cluster.
"""
import json
from contextlib import contextmanager
import os
import subprocess
import time
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import (MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, manifest_with_bounds,
                                     parquet_schema, write_avro)  # noqa: E402
from publication_fixture import sql  # noqa: E402

from importlib import import_module

origins = import_module("managed-v3-delete-guard").origins

@contextmanager
def committing_origin(objects, route, pointer, routes=()):
    """Like origins(), but records POST (commitTable) bodies instead of 405s.

    The TRUNCATE case needs to observe the overwrite commit: its requirements
    and the deleted files.  Each POST advances the served metadata to an
    EMPTY table (no snapshots) so a post-truncate scan reads zero rows.
    """
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    import re
    loads = []
    posts = []
    state = {"pointer": pointer, "metadata": objects[pointer], "generation": 0}

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            if self.command == "PUT":
                # commitTable first writes the new manifest + manifest list
                # to object storage; accept and serve them back on GET.
                objects[self.path] = body
                self.send_response(200)
                self.send_header("ETag", '"fixture"')
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if self.command == "POST":
                # A real catalog writes every commit under NEW paths and
                # returns the COMMITTED metadata (whose current-snapshot-id is
                # the new snapshot), so the client's block cache never sees
                # stale bytes and the ledger's re-point targets a snapshot the
                # catalog serves.  Mirror that: build the new snapshot from
                # the request's add-snapshot update, record it in the
                # metadata, publish under a fresh versioned location.
                req = json.loads(body)
                posts.append(req)
                state["generation"] += 1
                added = [u["snapshot"] for u in req.get("updates", []) if u.get("action") == "add-snapshot"]
                new_snap = added[0] if added else None
                new_meta = json.loads(state["metadata"])
                if new_snap is not None:
                    new_snap = dict(new_snap)
                    new_snap.setdefault("schema-id", 0)
                    m = dict(new_meta)
                    m["current-snapshot-id"] = new_snap["snapshot-id"]
                    m["refs"] = {"main": {"type": "branch", "snapshot-id": new_snap["snapshot-id"]}}
                    m["snapshots"] = m.get("snapshots", []) + [new_snap]
                    m["last-sequence-number"] = int(m.get("last-sequence-number", 0)) + 1
                    state["metadata"] = json.dumps(m).encode()
                else:
                    state["metadata"] = json.dumps(_empty_metadata(state["metadata"])).encode()
                base, _, ext = pointer.rpartition(".")
                state["pointer"] = f"{base}-v{state['generation']}.{ext}"
                # the client fetches the metadata document from OBJECT storage
                # under the location's path, not from the catalog origin
                objects["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]
                data = json.dumps({"metadata-location": state["pointer"],
                                   "metadata": json.loads(state["metadata"])}).encode()
            elif self.path == route or self.path in routes:
                loads.append(self.path.rsplit("/", 1)[-1])
                data = json.dumps({"metadata-location": state["pointer"],
                                   "metadata": json.loads(state["metadata"])}).encode()
            elif self.path == pointer or self.path.endswith(state["pointer"].split("://", 1)[1]):
                # the metadata document the catalog points at follows the
                # latest commit so post-truncate scans see an empty table
                data = state["metadata"]
            elif self.path in objects:
                data = objects[self.path]
            else:
                self.send_error(404)
                return
            size = len(data)
            byte_range = self.headers.get("Range")
            if byte_range:
                m = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not m or int(m[1]) >= size:
                    self.send_error(416)
                    return
                start = int(m[1])
                end = min(int(m[2]) + 1, size) if m[2] else size
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{size}")
                data = data[start:end]
            else:
                self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", posts, loads
        finally:
            server.shutdown()
            worker.join()


def _empty_metadata(metadata_json):
    m = json.loads(metadata_json)
    m["current-snapshot-id"] = None
    m["refs"] = {}
    m["snapshots"] = []
    m["snapshot-log"] = []
    return m


FIELDS = [{"id": 1, "name": "score", "type": "long", "required": False},
          {"id": 2, "name": "label", "type": "string", "required": True}]
HEAD = 501
FILES, ROWS_PER_FILE = 5, 20000
BIG_FILES, BIG_ROWS_PER_FILE = 4, 250000	# 1M rows = 10,000 pages > the 1000-block cap


def materialize(directory, location, table_uuid, files=FILES, rows_per_file=ROWS_PER_FILE, *,
               snapshot=HEAD):
    arrow_schema = parquet_schema(FIELDS)
    paths = []
    for n in range(files):
        path = directory / f"f{n}.parquet"
        scores = pa.array([n * rows_per_file + i for i in range(rows_per_file)], type=pa.int64())
        labels = pa.array([f"g{n % 3}"] * rows_per_file, type=pa.string())
        pq.write_table(pa.Table.from_arrays([scores, labels], schema=arrow_schema), path,
                       store_schema=False)
        paths.append(path)
    write_snapshot(directory, location, table_uuid, FIELDS, paths, rows_per_file,
                   snapshot=snapshot)


def write_snapshot(directory, location, table_uuid, fields, paths, rows_per_file, *, metrics=None,
                   snapshot=HEAD):
    """Write v2 metadata for equal-size files produced by the caller, under
    snapshot id `snapshot`: a table committed again gets a later one."""
    files = len(paths)
    schema = {"type": "struct", "schema-id": 0, "fields": fields}
    # One manifest listing all files keeps the manifest-list simple.
    manifest = directory / "data.avro"
    manifest_schema = MANIFEST_SCHEMA if metrics is None else manifest_with_bounds()
    write_avro(manifest, manifest_schema, {
        "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "data",
    }, [{
        "status": 1, "snapshot_id": snapshot,
        "data_file": {"content": 0, "file_path": f"{location}/{path.name}",
                      "file_format": "PARQUET", "record_count": rows_per_file, "partition": {},
                      "file_size_in_bytes": path.stat().st_size,
                      **(metrics[path.name] if metrics is not None else {})},
    } for path in paths])
    entry = {
        "manifest_path": f"{location}/{manifest.name}", "manifest_length": manifest.stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": snapshot, "added_files_count": files, "existing_files_count": 0,
        "deleted_files_count": 0, "added_rows_count": files * rows_per_file, "existing_rows_count": 0,
        "deleted_rows_count": 0,
    }
    listing = directory / "snap.avro"
    write_avro(listing, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": str(snapshot), "parent-snapshot-id": "null",
        "sequence-number": "1", "format-version": "2",
    }, [entry])
    (directory / "metadata.json").write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location,
        "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": max(f["id"] for f in fields),
        "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
        "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "current-snapshot-id": snapshot,
        "refs": {"main": {"type": "branch", "snapshot-id": snapshot}},
        "snapshots": [{"snapshot-id": snapshot, "sequence-number": 1, "schema-id": 0, "timestamp-ms": 1,
                       "manifest-list": f"{location}/{listing.name}", "summary": {"operation": "append"}}],
        "snapshot-log": [{"snapshot-id": snapshot, "timestamp-ms": 1}],
    }))


def attach(db, endpoint):
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE TABLE events (score bigint, label text) USING lakehouse WITH (write_mode='cow');
        SELECT lakehouse.attach_table('events', '{db}.events', 'catalog');
    """)


def exercise(db, directory):
    table_uuid = uuid4()
    location = f"s3://warehouse/{db}"
    materialize(directory, location, table_uuid)
    objects = {f"/warehouse/{db}/{path.name}": path.read_bytes() for path in directory.iterdir()}
    total = FILES * ROWS_PER_FILE
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    ns = f"/v1/enrolled/namespaces/{db}"
    route = f"{ns}/tables/events"
    # listTables + loadTable for the IMPORT happy path.  The second table
    # carries a NOT NULL column and a comma in its name (LIMIT TO is a JSON
    # array on the wire), and collides with the local `events` relation.
    other = "sales,2024"
    objects[f"{ns}/tables"] = json.dumps({"identifiers": [
        {"namespace": [db], "name": "events"},
        {"namespace": [db], "name": other},
        {"namespace": [db], "name": "skipped"},
    ]}).encode()
    metadata = json.loads((directory / "metadata.json").read_bytes())
    # A real REST catalog answers loadTable (the table URL) with metadata
    # INLINE; the reader then follows metadata-location for the manifest
    # list.  load_table URL-encodes each identifier component (comma -> %2C).
    from urllib.parse import quote
    inline = json.dumps({"metadata-location": f"{location}/metadata.json", "metadata": metadata}).encode()
    objects[route] = inline
    objects[f"{ns}/tables/{quote(other, safe='')}"] = inline
    objects[f"{ns}/tables/skipped"] = inline
    with origins(objects) as (endpoint, calls):
        attach(db, endpoint)
        # The ordinary scan count (ANALYZE reads this stream).  A ctid
        # reference keeps the query off the count(*) / CustomScan shortcuts.
        assert sql(db, "SELECT count(*) FROM events WHERE ctid::text IS NOT NULL") == str(total)

        def analyze_table(name, expected_rows, runs=4, tol=0.15):
            """ANALYZE repeatedly; reltuples must land near the truth and stay there."""
            out = []
            for _ in range(runs):
                sql(db, f"ANALYZE {name}")
                relpages, reltuples = sql(db, f"SELECT relpages || ':' || reltuples FROM pg_class WHERE relname='{name}'").split(":")
                out.append((int(relpages), float(reltuples)))
                assert 0 < float(reltuples) < expected_rows * 1.5, (name, out)
                assert 0 < int(relpages) <= 1000, (name, out)
            assert abs(out[-1][1] - expected_rows) / expected_rows < tol, (name, out)
            assert abs(out[-1][1] - out[0][1]) / max(out[0][1], 1) < 0.05, (name, out)
            return out

        # Slice 1: repeated ANALYZE on a multi-file cow table must converge.
        estimates = analyze_table("events", total)
        first, last = estimates[0][1], estimates[-1][1]
        # 3 distinct labels across every file: absolute ndv (3) or the ratio
        # form (-3/reltuples); both prove the sample saw more than one file.
        # Staged-mode table (no published base, only local delta segments):
        # the ANALYZE window is sized from the delta ledger, so reltuples
        # must track the staged rows across runs instead of inflating.
        sql(db, f"""
            CREATE TABLE staged (score bigint, label text) USING lakehouse
                WITH (table='{db}.nostage', endpoint='http://127.0.0.1:9', write_mode='staged');
        """)
        staged_rows = 2500
        sql(db, f"INSERT INTO staged SELECT g, 's' || (g % 7) FROM generate_series(1, {staged_rows}) g")
        staged_estimates = []
        for _ in range(3):
            sql(db, "ANALYZE staged")
            staged_estimates.append(float(sql(db, "SELECT reltuples::float8 FROM pg_class WHERE relname='staged'")))
        assert all(abs(e - staged_rows) / staged_rows < 0.05 for e in staged_estimates), staged_estimates
        distinct = float(sql(db, "SELECT n_distinct FROM pg_stats WHERE tablename='events' AND attname='label'"))
        assert distinct == 3 or -0.7 < distinct < -0.01, distinct
        ndv = distinct if distinct > 0 else round(-distinct * last)
        assert ndv == 3, (distinct, last)
        size = int(sql(db, "SELECT pg_relation_size('events')"))
        assert 0 < size <= 1000 * 8192, size

        # Validation scans (SET NOT NULL, VALIDATE CONSTRAINT, ATTACH
        # PARTITION's constraint check) run their scan loop inside the
        # per-tuple memory context, which core resets after every row: the
        # scan's formed tuple must live in the slot's context (ea28808caf0),
        # or the second row died with "pfree called with invalid pointer".
        # This is the cow path of that fix; the regress covers staged tables.
        # A constraint the last files break is refused by core: the scan
        # reached them.
        sql(db, "ALTER TABLE events ALTER COLUMN score SET NOT NULL")
        sql(db, "ALTER TABLE events ADD CONSTRAINT score_nonneg CHECK (score >= 0) NOT VALID; "
                "ALTER TABLE events VALIDATE CONSTRAINT score_nonneg")
        try:
            sql(db, "ALTER TABLE events ADD CONSTRAINT score_small CHECK (score < 90000) NOT VALID; "
                    "ALTER TABLE events VALIDATE CONSTRAINT score_small")
            raise AssertionError("a constraint the last files break was validated")
        except RuntimeError as e:
            assert "score_small" in str(e) and "violated by some row" in str(e), e
        print(json.dumps({"case": "managed-validation-scans", "rows": total}), flush=True)

        # The identity keys of a table with rows are fixed: setting
        # warehouse or s3_endpoint to another value is refused (it served
        # another table's files through these columns before the guard);
        # the rows are unchanged after the refusals. This table's identity
        # is its attach row, so without a table option the option's own
        # validation answers first.
        for statement in ("ALTER TABLE events SET (table = 'ns.other', endpoint = 'http://10.0.0.9:9000', "
                          "warehouse = 'drift', s3_endpoint = 'http://10.0.0.9:9000')",
                          "ALTER TABLE events SET (warehouse = 'drift')",
                          "ALTER TABLE events SET (s3_endpoint = 'http://10.0.0.9:9000')"):
            try:
                sql(db, statement)
                raise AssertionError(f"not refused: {statement}")
            except RuntimeError as e:
                words = "once its identity is fixed" if "table = " in statement else 'the "table" option is required'
                assert words in str(e), e
        assert sql(db, "SELECT count(*) FROM events").strip() == str(total)
        print(json.dumps({"case": "managed-identity-keys-guarded", "rows": total}), flush=True)

        # A table past the 1000-block cap (10,000 pages) must analyze without
        # reading past the (clamped) relfile, with the window re-derived from
        # the manifest so reltuples still lands on the truth.
        big_uuid = uuid4()
        big_location = f"s3://warehouse/{db}big"
        big_dir = directory / "big"
        big_dir.mkdir()
        materialize(big_dir, big_location, big_uuid, BIG_FILES, BIG_ROWS_PER_FILE)
        big_total = BIG_FILES * BIG_ROWS_PER_FILE
        for path in big_dir.iterdir():
            objects[f"/warehouse/{db}big/{path.name}"] = path.read_bytes()
        big_metadata = json.loads((big_dir / "metadata.json").read_bytes())
        objects[f"/v1/enrolled/namespaces/{db}/tables/eventsbig"] = json.dumps(
            {"metadata-location": f"{big_location}/metadata.json", "metadata": big_metadata}).encode()
        sql(db, f"""
            CREATE TABLE eventsbig (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('eventsbig', '{db}.eventsbig', 'catalog');
        """)
        assert sql(db, "SELECT count(*) FROM eventsbig WHERE ctid::text IS NOT NULL") == str(big_total)
        # First ANALYZE: 1-block universe -> exact count; relpages then
        # reflects reltuples/100 clamped to 1000 (core stores it).
        big_estimates = analyze_table("eventsbig", big_total)
        assert sql(db, "SELECT relpages FROM pg_class WHERE relname='eventsbig'") == "1000"
        # The small table's universe is 1000 pages (100k rows / 100) after
        # its first ANALYZE: sampled, not read in full.
        assert sql(db, "SELECT relpages FROM pg_class WHERE relname='events'") == "1000"

        # Slice 3 (TRUNCATE, cow): the table's published base is deleted by an
        # overwrite snapshot committed at PRE_COMMIT.  Observed through a
        # commit-capturing origin: the requirements carry AssertRefSnapshotId
        # on the base, the only update is a snapshot whose summary operation
        # is "overwrite" with every base file deleted, and a post-truncate
        # scan reads zero rows.  ROLLBACK must post nothing.
        cow_uuid = uuid4()
        cow_location = f"s3://warehouse/{db}cow"
        cow_dir = directory / "cow"
        cow_dir.mkdir()
        materialize(cow_dir, cow_location, cow_uuid, 2, 500)
        cow_total = 2 * 500
        cow_objects = {f"/warehouse/{db}cow/{q.name}": q.read_bytes() for q in cow_dir.iterdir()}
        cow_objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
        cow_metadata = (cow_dir / "metadata.json").read_bytes()
        cow_pointer = f"{cow_location}/metadata.json"
        cow_route = f"/v1/enrolled/namespaces/{db}/tables/eventsco"
        cow_objects[f"{cow_pointer}"] = cow_metadata
        with committing_origin(cow_objects, cow_route, cow_pointer) as (cow_endpoint, posts, _cow_loads):
            sql(db, f"""
                CREATE SERVER cowcat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{cow_endpoint}', warehouse 'smoke', s3_endpoint '{cow_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER cowcat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE eventsco (score bigint, label text) USING lakehouse WITH (write_mode='cow');
                SELECT lakehouse.attach_table('eventsco', '{db}.eventsco', 'cowcat');
            """)
            assert sql(db, "SELECT count(*) FROM eventsco WHERE ctid::text IS NOT NULL") == str(cow_total)
            sql(db, "BEGIN; TRUNCATE eventsco; ROLLBACK;")
            assert posts == [], posts
            assert sql(db, "SELECT count(*) FROM eventsco WHERE ctid::text IS NOT NULL") == str(cow_total)
            sql(db, "TRUNCATE eventsco")
            assert len(posts) == 1, posts
            reqs = posts[0].get("requirements", [])
            assert any(r.get("type") == "assert-ref-snapshot-id" and r.get("ref") == "main"
                       and r.get("snapshot-id") == HEAD for r in reqs), reqs
            assert any(r.get("type") == "assert-table-uuid" and r.get("uuid") == str(cow_uuid) for r in reqs), reqs
            snapshots = [u["snapshot"] for u in posts[0].get("updates", []) if u.get("action") == "add-snapshot"]
            assert len(snapshots) == 1, posts[0].get("updates")
            summary = snapshots[0]["summary"]
            assert summary.get("operation") in ("overwrite", "delete"), summary
            assert int(summary.get("deleted-data-files", "0")) == 2 and int(summary.get("added-data-files", "0")) == 0, summary
            assert sql(db, "SELECT count(*) FROM eventsco WHERE ctid::text IS NOT NULL") == "0"
            # A column whose type differs from the Iceberg table's is refused
            # when the write session opens (lakehouse_rowcodec's types must
            # equal the table's current field types, both write faces): the
            # file would carry the local type under the table's field id.
            sql(db, f"""
                CREATE TABLE eventsco_narrow (score bigint, label integer) USING lakehouse
                    WITH (write_mode='cow');
                SELECT lakehouse.attach_table('eventsco_narrow', '{db}.eventsco', 'cowcat');
            """)
            try:
                sql(db, "INSERT INTO eventsco_narrow VALUES (1, 2)")
                raise AssertionError("a narrowed column type opened a managed write session")
            except RuntimeError as e:
                assert "08000" in str(e) and "the definition writes Int" in str(e), e
            assert len(posts) == 1, posts
            print(json.dumps({"case": "managed-write-type-check"}), flush=True)
        # staged + published base (#164): readers pin the relation's published base (managed_tables.base_snapshot_id, else the largest published snapshot id),
        # so a ledger DELETE alone cannot hide published rows.  TRUNCATE deletes
        # the unpublished segments (MVCC) and, at PRE_COMMIT, overwrites THAT
        # base (pinned) and re-points the ledger's published rows at the new
        # snapshot so install_staged_read follows.  Read after the truncate.
        st_uuid = uuid4()
        st_location = f"s3://warehouse/{db}st"
        st_dir = directory / "st"
        st_dir.mkdir()
        materialize(st_dir, st_location, st_uuid, 2, 500)
        st_objects = {f"/warehouse/{db}st/{q.name}": q.read_bytes() for q in st_dir.iterdir()}
        st_objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
        st_pointer = f"{st_location}/metadata.json"
        st_route = f"/v1/enrolled/namespaces/{db}/tables/eventsst"
        st_objects[st_pointer] = (st_dir / "metadata.json").read_bytes()
        with committing_origin(st_objects, st_route, st_pointer) as (st_endpoint, st_posts, _st_loads):
            sql(db, f"""
                CREATE SERVER stcat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{st_endpoint}', warehouse 'smoke', s3_endpoint '{st_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER stcat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE eventsst (score bigint, label text) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.attach_table('eventsst', '{db}.eventsst', 'stcat');
                -- one PUBLISHED ledger row pointing at base HEAD: #164 reads
                -- the rows from that catalog snapshot, the payload is unused.
                INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count, published, published_snapshot_id)
                    VALUES ('eventsst'::regclass, decode('5b5d', 'hex'), 0, true, {HEAD});
                -- plus an UNPUBLISHED segment the truncate must DELETE.
                INSERT INTO eventsst VALUES (-1, 'unpublished');
            """)
            assert sql(db, "SELECT count(*) FROM eventsst WHERE ctid::text IS NOT NULL") == str(2 * 500 + 1)
            # ROLLBACK: the ledger DELETE is undone and no overwrite is posted.
            sql(db, "BEGIN; TRUNCATE eventsst; ROLLBACK;")
            assert st_posts == [], st_posts
            assert sql(db, "SELECT count(*) FROM eventsst WHERE ctid::text IS NOT NULL") == str(2 * 500 + 1)
            assert sql(db, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid='eventsst'::regclass AND NOT published") == "1"
            # Same-transaction read after the truncate: the published base
            # must NOT be installed for the truncating transaction's own
            # reads.  (One psql invocation: the txn and the read share a
            # session; sql() starts a fresh process per call.)
            same_txn = sql(db, "BEGIN; TRUNCATE eventsst; "
                              "SELECT count(*) FROM eventsst WHERE ctid::text IS NOT NULL; "
                              "COMMIT;")
            assert same_txn == "0", ("same-txn read served the published base", same_txn)
            assert len(st_posts) == 1, st_posts
            st_reqs = st_posts[0].get("requirements", [])
            assert any(r.get("type") == "assert-ref-snapshot-id" and r.get("snapshot-id") == HEAD for r in st_reqs), st_reqs
            # the unpublished segment is gone, the published row follows the new base
            assert sql(db, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid='eventsst'::regclass AND NOT published") == "0"
            assert sql(db, "SELECT count(DISTINCT published_snapshot_id) FROM lakehouse.lakehouse_delta_segments WHERE relid='eventsst'::regclass AND published") == "1"
            assert sql(db, "SELECT published_snapshot_id <> " + str(HEAD) + " FROM lakehouse.lakehouse_delta_segments WHERE relid='eventsst'::regclass AND published") in ("t", "t\nt"), "published row must be re-pointed"
            # the read that the reviewer demanded: the published rows are gone
            assert sql(db, "SELECT count(*) FROM eventsst WHERE ctid::text IS NOT NULL") == "0"
            sql(db, "DROP TABLE eventsst; DROP USER MAPPING FOR CURRENT_USER SERVER stcat; DROP SERVER stcat")
        # TRUNCATE semantics must be STATE-driven, never session-GUC-driven:
        # a cow table (no write_mode reloption) truncated from a session with
        # write_mode=staged still overwrites its base; a GUC-staged table's
        # ledger rows are deleted from a default session.
        with committing_origin(cow_objects, cow_route.replace("eventsco", "eventsco2"), cow_pointer) as (c2_endpoint, c2_posts, _c2_loads):
            sql(db, f"""
                CREATE SERVER cowcat2 FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{c2_endpoint}', warehouse 'smoke', s3_endpoint '{c2_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER cowcat2 OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE eventsco2 (score bigint, label text) USING lakehouse WITH (write_mode='cow');
                SELECT lakehouse.attach_table('eventsco2', '{db}.eventsco2', 'cowcat2');
            """)
            assert sql(db, "SELECT count(*) FROM eventsco2 WHERE ctid::text IS NOT NULL") == str(cow_total)
            # the mode flip must happen in the SAME session as the TRUNCATE
            guc_trunc = sql(db, "BEGIN; SET LOCAL lakehouse.write_mode = 'staged'; TRUNCATE eventsco2; COMMIT;")
            assert len(c2_posts) == 1, ("cow table truncated under write_mode=staged posted nothing", c2_posts)
            assert sql(db, "SELECT count(*) FROM eventsco2 WHERE ctid::text IS NOT NULL") == "0"
        sql(db, "DROP TABLE eventsco2; DROP USER MAPPING FOR CURRENT_USER SERVER cowcat2; DROP SERVER cowcat2")

        # REPEATABLE READ: a segment committed by another transaction after this
        # one began must still be truncated (heap semantics); the ledger DELETE
        # runs under a fresh snapshot, not the transaction snapshot.
        with committing_origin(st_objects, st_route.replace("eventsst", "evrr"), st_pointer) as (rr_endpoint, rr_posts, _rr_loads):
            sql(db, f"""
                CREATE SERVER rrcat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{rr_endpoint}', warehouse 'smoke', s3_endpoint '{rr_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER rrcat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE evrr (score bigint, label text) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.attach_table('evrr', '{db}.evrr', 'rrcat');
                INSERT INTO evrr VALUES (1, 'a');
            """)
            # Session A holds an RR transaction open (psql driven through a
            # pipe); session B commits an INSERT in between; A then truncates.
            import subprocess
            env = dict(os.environ)
            a = subprocess.Popen(["psql", "-XqAt", "-d", db], stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
            try:
                a.stdin.write("BEGIN ISOLATION LEVEL REPEATABLE READ;\nSELECT count(*) FROM evrr;\n")
                a.stdin.flush()
                # let A take its snapshot before B commits
                import time
                time.sleep(0.5)
                sql(db, "INSERT INTO evrr VALUES (2, 'b');")
                a.stdin.write("TRUNCATE evrr;\nCOMMIT;\nSELECT count(*) FROM evrr;\n\\q\n")
                a.stdin.flush()
                out, err = a.communicate(timeout=60)
            finally:
                if a.poll() is None:
                    a.kill()
            assert "ERROR" not in err, err
            assert out.strip().splitlines()[-1] == "0", ("RR truncate left a concurrently committed segment", out)
        # A READ-PINNED cow table (attach row carries snapshot_id): TRUNCATE must
        # act on the head, never read a dangling pin at PRE_COMMIT (use-after-
        # free, freed bytes reaching the client and the log), and must post
        # its overwrite despite the pin.
        with committing_origin(cow_objects, cow_route.replace("eventsco", "eventspin"), cow_pointer) as (pin_endpoint, pin_posts, _pin_loads):
            sql(db, f"""
                CREATE SERVER pincat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{pin_endpoint}', warehouse 'smoke', s3_endpoint '{pin_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER pincat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE eventspin (score bigint, label text) USING lakehouse WITH (write_mode='cow');
                SELECT lakehouse.attach_table('eventspin', '{db}.eventspin', 'pincat');
                UPDATE lakehouse.managed_tables SET snapshot_id = '{HEAD}' WHERE relid = 'eventspin'::regclass;
            """)
            assert sql(db, "SELECT count(*) FROM eventspin WHERE ctid::text IS NOT NULL") == str(cow_total)
            pin_trunc = sql(db, "BEGIN; TRUNCATE eventspin; COMMIT;")
            assert "ERROR" not in pin_trunc, pin_trunc
            assert len(pin_posts) == 1, ("pinned cow truncate did not post its overwrite", pin_posts)
            # The pin is a READ pin: a pinned read still sees its snapshot
            # (correct Iceberg semantics).  The truncate acted on the HEAD:
            # the catalog now serves an empty table to any pin-free reader.
            pin_reqs = pin_posts[0].get("requirements", [])
            assert any(q.get("type") == "assert-ref-snapshot-id" and q.get("snapshot-id") == HEAD for q in pin_reqs), pin_reqs
            pin_free = sql(db, "UPDATE lakehouse.managed_tables SET snapshot_id = NULL WHERE relid = 'eventspin'::regclass; "
                              "SELECT count(*) FROM eventspin WHERE ctid::text IS NOT NULL;")
            assert pin_free.strip().splitlines()[-1] == "0", ("head is not empty after the pinned truncate", pin_free)
        sql(db, "DROP TABLE eventspin; DROP USER MAPPING FOR CURRENT_USER SERVER pincat; DROP SERVER pincat")

        # Two-phase PRE_COMMIT: when a LATER table's base proof fails, the
        # EARLIER table must not have been truncated remotely.  Both tables
        # share one origin; the failing table's ledger row names a snapshot
        # the proof rejects, while the other's is correct.
        #
        # The PRE_COMMIT walk is a dynahash seq search, so which table it
        # visits first is not this fixture's choice — and only the order
        # "good table first" can tell two-phase from single-phase commit
        # (bad-first fails before either could post anything).  Round 1
        # therefore runs the statement until the good table is PROVEN to be
        # prepared before the failing one, swapping the roles when the walk
        # met the bad table first (same keys, same fresh hash per
        # transaction: identical statements visit in the same order —
        # asserted).  Round 1 also establishes WHICH table that is, so
        # round 2 makes that very table the bad one: the swap branch runs
        # deterministically on every cluster, not by luck of the OIDs.
        tp_rounds = []
        with committing_origin(cow_objects, cow_route.replace("eventsco", "mt_a"), cow_pointer,
                              routes={cow_route.replace("eventsco", "mt_b")}) as (tp_endpoint, tp_posts, tp_loads):
            sql(db, f"""
                CREATE SERVER tpcat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{tp_endpoint}', warehouse 'smoke', s3_endpoint '{tp_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER tpcat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE mt_a (score bigint, label text) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.attach_table('mt_a', '{db}.mt_a', 'tpcat');
                CREATE TABLE mt_b (score bigint, label text) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.attach_table('mt_b', '{db}.mt_b', 'tpcat');
                INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count, published, published_snapshot_id)
                    VALUES ('mt_a'::regclass, decode('5b5d','hex'), 0, true, {HEAD}),
                           ('mt_b'::regclass, decode('5b5d','hex'), 0, true, {HEAD} - 1);
            """)
            missing = HEAD - 1       # a snapshot id this catalog never served

            def set_base(table, snapshot_id):
                sql(db, "UPDATE lakehouse.lakehouse_delta_segments SET published_snapshot_id = " + str(snapshot_id) +
                       f" WHERE relid='{table}'::regclass AND published")

            def two_table_truncate_fails(code):
                """The whole statement must fail at COMMIT with nothing newly
                POSTed, whichever table the walk reached."""
                posted = len(tp_posts)
                sql(db, "BEGIN; TRUNCATE mt_a, mt_b; COMMIT;", error=code)
                assert len(tp_posts) == posted, (f"a {code} on a later table posted an overwrite", tp_posts)

            def two_phase_08000(good, bad, head):
                """`good` pinned at `head`; `bad` at a snapshot the catalog
                does NOT have, so its scan cannot even be opened (08000) — a
                deterministic phase-1 failure."""
                set_base(good, head)
                set_base(bad, missing)
                tp_loads.clear()
                two_table_truncate_fails("08000")
                assert tp_loads, "the failing table's base load was not recorded"
                swapped = tp_loads[0] == bad
                if swapped:
                    good, bad = bad, good
                    set_base(good, head)
                    set_base(bad, missing)
                    tp_loads.clear()
                    two_table_truncate_fails("08000")
                    assert tp_loads[0] == good, ("visit order changed between identical statements", tp_loads)
                # Order-observable proof, good-first: the good table's base
                # was loaded in phase 1 BEFORE the failing table's proof
                # failed, and still nothing was POSTed — a single-phase
                # commit would have posted the good table's overwrite before
                # reaching the failing table.
                assert tp_loads[0] == good and bad in tp_loads, ("the good table must be prepared before the failing table fails", tp_loads)
                return good, bad, swapped, list(tp_loads)

            good, bad, swapped, tp_order = two_phase_08000("mt_a", "mt_b", HEAD)
            tp_rounds.append({"good": good, "roles_swapped": swapped, "loads": tp_order})
            assert sql(db, f"SELECT count(*) FROM {good} WHERE ctid::text IS NOT NULL") == str(cow_total)
            # The good table alone now truncates cleanly (head advances to a
            # NEW snapshot)
            sql(db, f"TRUNCATE {good}")
            assert len(tp_posts) == 1, tp_posts
            assert sql(db, f"SELECT count(*) FROM {good} WHERE ctid::text IS NOT NULL") == "0"
            new_head = next(u["snapshot"]["snapshot-id"] for u in tp_posts[-1]["updates"] if u.get("action") == "add-snapshot")
            assert new_head not in (HEAD, missing), new_head
            # Now the 55000 shape: the head is NEWER than the bad table's
            # ledger base (the catalog still serves the older snapshot).
            # Its base proof fails with 55000 "published base is behind the
            # catalog"; the good table's repeat truncate is a no-op intent
            # and nothing is posted.
            set_base(bad, HEAD)
            sql(db, "BEGIN; TRUNCATE mt_a, mt_b; COMMIT;", error="55000")
            assert len(tp_posts) == 1, ("a 55000 on a later table posted an overwrite", tp_posts)
            # Round 2 — the swap branch, deterministically: round 1 proved
            # the walk reaches `good` first, so with `good` made the bad
            # table the statement meets the non-discriminating order at
            # once and the role swap must turn it into the discriminating
            # one.  The truncated table stays exactly as it was.
            good2, bad2, swapped2, tp_order2 = two_phase_08000(bad, good, new_head)
            assert swapped2, ("round 2 should have met the bad table first", tp_order2)
            assert (good2, bad2) == (good, bad), (good2, bad2)
            assert sql(db, f"SELECT count(*) FROM {good2} WHERE ctid::text IS NOT NULL") == "0"
            tp_rounds.append({"good": good2, "roles_swapped": swapped2, "loads": tp_order2})
        sql(db, "DROP TABLE mt_a; DROP TABLE mt_b; DROP USER MAPPING FOR CURRENT_USER SERVER tpcat; DROP SERVER tpcat")

        # A same-transaction COW table that NAMES AN EXISTING REMOTE TABLE
        # (CREATE ... WITH (table=...) — the primary cow flow) has that
        # table's rows; TRUNCATE must overwrite them like an earlier-txn
        # table's, never take the staged-only "nothing to overwrite" shortcut.
        with committing_origin(cow_objects, cow_route.replace("eventsco", "evsame"), cow_pointer) as (s2_endpoint, s2_posts, _s2_loads):
            sql(db, f"""
                CREATE SERVER samecat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{s2_endpoint}', warehouse 'smoke', s3_endpoint '{s2_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER samecat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            """)
            same_txn = sql(db, f"""
                BEGIN;
                CREATE TABLE evsame (score bigint, label text) USING lakehouse
                    WITH (table='{db}.evsame', write_mode='cow');
                SELECT lakehouse.attach_table('evsame', '{db}.evsame', 'samecat');
                SELECT count(*) FROM evsame WHERE ctid::text IS NOT NULL;
                TRUNCATE evsame;
                SELECT count(*) FROM evsame WHERE ctid::text IS NOT NULL;
                COMMIT;
                SELECT count(*) FROM evsame WHERE ctid::text IS NOT NULL;
            """)
            counts = [l for l in same_txn.strip().splitlines() if l.strip().isdigit()]
            assert counts == [str(cow_total), "0", "0"], ("same-txn cow table naming an existing remote", same_txn)
            assert len(s2_posts) == 1, ("same-txn cow truncate did not post its overwrite", s2_posts)
            sql(db, "DROP TABLE evsame")

        # Round-9 repro, with rows present: a same-txn table with NO reloption
        # under SET LOCAL write_mode=staged, and one with write_mode='staged',
        # both naming a remote whose head still holds every row.
        for label, guc, relopt in (("guc_staged_session", "SET LOCAL lakehouse.write_mode = 'staged';", ""),
                                   ("explicit_staged_mode", "", ", write_mode='staged'")):
            with committing_origin(cow_objects, cow_route.replace("eventsco", "evs3"), cow_pointer) as (s3_endpoint, s3_posts, _s3_loads):
                sql(db, f"""
                    CREATE SERVER s3cat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{s3_endpoint}', warehouse 'smoke', s3_endpoint '{s3_endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER s3cat OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """)
                out = sql(db, f"""
                    BEGIN;
                    {guc}
                    CREATE TABLE evs3 (score bigint, label text) USING lakehouse
                        WITH (table='{db}.evs3'{relopt});
                    SELECT lakehouse.attach_table('evs3', '{db}.evs3', 's3cat');
                    TRUNCATE evs3;
                    COMMIT;
                """)
                assert "ERROR" not in out, (label, out)
                assert len(s3_posts) == 1, (label, "same-txn table naming an existing remote did not post its overwrite", s3_posts)
                sql(db, "DROP TABLE evs3; DROP USER MAPPING FOR CURRENT_USER SERVER s3cat; DROP SERVER s3cat")

        # A RELOPTION-LESS table (the default shape) written under the default
        # cow GUC keeps its rows in the catalog head; truncated from a
        # write_mode=staged session it must STILL overwrite — the session GUC
        # says nothing about where the rows live (existence, not flavor).
        with committing_origin(cow_objects, cow_route.replace("eventsco", "evguc"), cow_pointer) as (g2_endpoint, g2_posts, _g2_loads):
            sql(db, f"""
                CREATE SERVER gucat FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{g2_endpoint}', warehouse 'smoke', s3_endpoint '{g2_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER gucat OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE TABLE evguc (score bigint, label text) USING lakehouse;
                SELECT lakehouse.attach_table('evguc', '{db}.evguc', 'gucat');
            """)
            assert sql(db, "SELECT count(*) FROM evguc WHERE ctid::text IS NOT NULL") == str(cow_total)
            sql(db, "BEGIN; SET LOCAL lakehouse.write_mode = 'staged'; TRUNCATE evguc; COMMIT;")
            assert len(g2_posts) == 1, ("reloption-less cow table truncated under write_mode=staged posted nothing", g2_posts)
            assert sql(db, "SELECT count(*) FROM evguc WHERE ctid::text IS NOT NULL") == "0"
            # A GUC-flavor staged table (no write_mode reloption) whose remote
            # Iceberg table does NOT exist: staged-only rows never reach the
            # catalog, so TRUNCATE must delete the ledger rows and make NO write
            # session against the absent remote table — from a STAGED session AND
            # from a default (cow) session alike (the catalog's "not found" is
            # the only "nothing to overwrite").
            sql(db, f"""
                CREATE SERVER abs FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{g2_endpoint}', warehouse 'smoke', s3_endpoint '{g2_endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER abs OPTIONS (token 't');
                CREATE TABLE gsabs (id int) USING lakehouse;
                SELECT lakehouse.attach_table('gsabs', 'absent.ns_absent', 'abs');
            """)
            # every statement in ONE session: the GUC flavor must hold for the
            # INSERT (ledger capture) and for the TRUNCATE (skip the overwrite)
            guc_abs = sql(db, "SET lakehouse.write_mode = 'staged';"
                              "INSERT INTO gsabs VALUES (1), (2);"
                              "SELECT count(*) FROM gsabs WHERE ctid::text IS NOT NULL;"
                              "TRUNCATE gsabs;"
                              "SELECT count(*) FROM gsabs WHERE ctid::text IS NOT NULL;")
            assert "ERROR" not in guc_abs, guc_abs
            counts = [l for l in guc_abs.strip().splitlines() if l.strip().isdigit()]
            assert counts == ["2", "0"], ("GUC-staged absent-remote truncate", guc_abs)
            # same shape, truncated from a DEFAULT (cow-flavored) session
            sql(db, "SET lakehouse.write_mode = 'staged'; INSERT INTO gsabs VALUES (3), (4);")
            # same shape, TRUNCATE issued from a session whose GUC is the
            # DEFAULT (cow-flavored entry): the catalog's "not found" — not
            # the flavor — decides that there is nothing to overwrite.
            sql(db, "SET lakehouse.write_mode = 'staged'; INSERT INTO gsabs VALUES (3), (4);")
            guc_abs2 = sql(db, "TRUNCATE gsabs;")
            assert "ERROR" not in guc_abs2, guc_abs2
            # read back in a STAGED session (a cow-flavored read of a ledger-
            # only table would scan the absent catalog)
            assert sql(db, "SET lakehouse.write_mode = 'staged';"
                          "SELECT count(*) FROM gsabs WHERE ctid::text IS NOT NULL;").strip().splitlines()[-1] == "0"
            sql(db, "DROP TABLE gsabs; DROP USER MAPPING FOR CURRENT_USER SERVER abs; DROP SERVER abs")
            # An UNREACHABLE catalog is never "nothing to overwrite": loud.
            sql(db, f"""
                CREATE SERVER dead FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint 'http://127.0.0.1:9', warehouse 'wh');
                CREATE USER MAPPING FOR CURRENT_USER SERVER dead OPTIONS (token 't');
                CREATE TABLE gsdead (id int) USING lakehouse;
                SELECT lakehouse.attach_table('gsdead', 'absent.ns_dead', 'dead');
            """)
            # (sql(error=...) asserts the SQLSTATE in stderr)
            sql(db, "SET lakehouse.write_mode = 'staged'; INSERT INTO gsdead VALUES (1);"
                   "TRUNCATE gsdead;", error="08000")
            sql(db, "DROP TABLE gsdead; DROP USER MAPPING FOR CURRENT_USER SERVER dead; DROP SERVER dead")
        sql(db, "DROP TABLE evguc; DROP USER MAPPING FOR CURRENT_USER SERVER gucat; DROP SERVER gucat")

        sql(db, "DROP TABLE evrr; DROP USER MAPPING FOR CURRENT_USER SERVER rrcat; DROP SERVER rrcat")
        sql(db, "DROP TABLE eventsco; DROP USER MAPPING FOR CURRENT_USER SERVER cowcat; DROP SERVER cowcat")

        # Slice 2: IMPORT happy path through the same origin.
        sql(db, f"""
            CREATE SCHEMA imported;
            CREATE TABLE imported.events (id int);
            IMPORT FOREIGN SCHEMA {db} EXCEPT (skipped) FROM SERVER catalog INTO imported;
        """)
        rows = sql(db, """
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            WHERE n.nspname='imported' AND c.relkind='f' ORDER BY 1, a.attnum
        """)
        # Iceberg `required: true` (label) -> NOT NULL; `score` is optional.
        assert rows == "\n".join([
            'events_1|score|bigint|f',
            'events_1|label|text|t',
            'sales,2024|score|bigint|f',
            'sales,2024|label|text|t',
        ]), rows
        # Pushdown: EXCEPT is applied before load_table, so the excluded
        # table is listed but never loaded.
        listed = [p for (m, p) in calls if m == "GET" and p == f"{ns}/tables"]
        assert len(listed) == 1, listed
        assert not [p for (m, p) in calls if p == f"{ns}/tables/skipped"], "EXCEPT table was loaded"
        # LIMIT TO with a comma-bearing quoted name, pushed as a JSON array.
        # "sales,2024" already exists from the EXCEPT import, and LIMIT TO
        # cannot rename a collision (core would drop the renamed CREATE), so
        # the listing happens and the import fails loudly with 42P07.
        n_before = len(calls)
        err = sql(db, f'IMPORT FOREIGN SCHEMA {db} LIMIT TO ("{other}") FROM SERVER catalog INTO imported', error="42P07")
        new_calls = calls[n_before:]
        assert [p for (m, p) in new_calls if p == f"{ns}/tables"], new_calls
        assert not [p for (m, p) in new_calls if p.endswith("/skipped")], new_calls
        # The failed import created nothing (still events_1 + sales,2024).
        assert sql(db, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='imported' AND c.relkind='f'") == "2"
        # A fresh schema lets LIMIT TO land the comma name and proves the
        # allow-list matched it exactly (only that table is loaded).
        n_before = len(calls)
        sql(db, f'CREATE SCHEMA imported2; IMPORT FOREIGN SCHEMA {db} LIMIT TO ("{other}") FROM SERVER catalog INTO imported2')
        new_calls = calls[n_before:]
        assert [p for (m, p) in new_calls if p == f"{ns}/tables/{quote(other, safe='')}"], new_calls
        assert not [p for (m, p) in new_calls if p == route or p.endswith("/skipped")], new_calls
        assert sql(db, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='imported2' AND c.relkind='f'") == "1"
        print(json.dumps({"case": "managed-analyze-convergence", "files": FILES, "rows": total,
                          "estimates": estimates, "label_n_distinct": distinct,
                          "big_table": {"rows": big_total, "estimates": big_estimates},
                          "staged_table": {"rows": staged_rows, "estimates": staged_estimates},
                          "relation_size": size,
                          "cow_truncate_under_staged_guc": {"posts": len(c2_posts), "read_after": 0},
                          "rr_truncate_sees_concurrent_commit": True,
                          "pinned_cow_truncate": {"posts": len(pin_posts), "read_after": 0},
                          "guc_staged_absent_remote_truncate": 0,
                          "unreachable_catalog_truncate_is_loud": True,
                          "guc_staged_absent_remote_truncate_default_session": 0,
                          "reloptionless_cow_truncate_under_staged_guc": {"posts": len(g2_posts), "read_after": 0},
                          "same_txn_cow_naming_existing_remote": {"posts": len(s2_posts), "read_after": 0},
                          "same_txn_existing_remote_guc_staged": 1, "same_txn_existing_remote_explicit_staged": 1,
                          "two_phase_truncate_later_55000": {"posts_total": len(tp_posts), "earlier_table_rows_after": cow_total,
                                                           "rounds": tp_rounds},
                          "staged_truncate_published_base": {"posts": len(st_posts), "rollback_posts": 0,
                                                            "unpublished_deleted": True, "base_repointed": True,
                                                            "same_txn_read": 0, "read_after": 0},
                          "cow_truncate": {"posts_rollback": 0, "requirements": len(reqs),
                                           "operation": summary.get("operation"),
                                           "deleted_data_files": int(summary.get("deleted-data-files", "0"))},
                          "import": {"tables": 2, "except_pushed": True, "collision": "events_1",
                                     "limit_to_collision_sqlstate": "42P07",
                                     "limit_to_comma_name_loaded": True}}))


if __name__ == "__main__":
    db = f"anl_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
