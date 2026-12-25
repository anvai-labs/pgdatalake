"""What each read face raises for an absent object, a refused one, or a
catalog pointer outside the approved root.

Run with the fork's psql and PG* pointing to a disposable cluster. A private
loopback origin serves a v3 table at its parent to three faces: a bound FDW
scan, an unbound FDW scan and a managed cut (its rows and its COUNT). Each
case removes one object, has the provider refuse one, or moves the catalog
pointer, and pins the SQLSTATE and the requests made
(specs/lakehouse/modules/retention.md, "Proof and loss"): a missing metadata
object is a failed observation, never a lost held object, and a missing
manifest list or manifest is a lost object at a bound scan start.
"""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from threading import Thread
from uuid import uuid4

from embedded_reader_fixture import V3_PARENT, V3_UUID
from publication_fixture import sql

guard = import_module("managed-v3-delete-guard")
refused = guard.refused


@contextmanager
def origin(objects, route):
    """Fake catalog and object store with two dials a case can turn: the
    catalog answer names `pointer[0]`, and a path in `refusals` is answered
    with that status. `calls` records (method, path)."""
    pointer, refusals, calls = [None], {}, []

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            calls.append((self.command, self.path))
            if self.command in {"POST", "PUT", "DELETE"}:
                self.send_error(405)
            elif self.path in refusals:
                self.send_error(refusals[self.path])
            elif self.path == route:
                self.reply(json.dumps({"metadata-location": pointer[0]}).encode())
            elif self.path in objects:
                self.reply(objects[self.path])
            else:
                self.send_error(404)

        def reply(self, data):
            byte_range = self.headers.get("Range")
            if byte_range:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not match or int(match[1]) >= len(data):
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) + 1, len(data)) if match[2] else len(data)
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{len(data)}")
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
            yield f"http://127.0.0.1:{server.server_port}", calls, pointer, refusals
        finally:
            server.shutdown()
            worker.join()


def exercise(db, reader, directory):
    location = f"s3://warehouse/{db}"
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    objects, anchor, _, _ = guard.anchor_objects(directory, location, V3_PARENT)
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    metadata = "/" + anchor.removeprefix("s3://")
    listing = f"/warehouse/{db}/metadata/snap-{V3_PARENT}.avro"
    manifests = sorted(path for path in objects if path.startswith(f"/warehouse/{db}/metadata/")
                       and path.endswith(".avro") and "/snap-" not in path)
    parquet = f"/warehouse/{db}/data/a.parquet"
    assert metadata and listing in objects and manifests and parquet in objects, sorted(objects)
    binding = uuid4()
    rows = ["10", "20", "20", "30"]

    with origin(objects, route) as (endpoint, calls, pointer, refusals):
        pointer[0] = anchor
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER bound FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
                catalog_prefix 'enrolled', s3_region 'us-east-1',
                storage_root '{location}', expected_table_uuid '{V3_UUID}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER bound OPTIONS (
                s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE published(score bigint) SERVER bound
                OPTIONS (table '{db}.events', snapshot_id '{V3_PARENT}');
            CREATE SERVER plain FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER plain OPTIONS (
                s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE unpinned(score bigint) SERVER plain
                OPTIONS (table '{db}.events', snapshot_id '{V3_PARENT}');
            CREATE SERVER managed_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE TABLE managed(score bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('managed', '{db}.events', 'managed_catalog');
            SELECT lakehouse.enroll_managed_capture_with_anchor('managed', '{db}.events',
                'managed_catalog', '{uuid4()}', '{binding}', '{uuid4()}', '{V3_UUID}',
                '{location}', 0, 0, {V3_PARENT});
            GRANT SELECT ON managed TO {reader};
            GRANT USAGE ON SCHEMA lakehouse TO {reader};
            CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;
            CREATE USER MAPPING FOR {reader} SERVER reader OPTIONS (
                purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            SELECT lakehouse.grant_managed_read('{binding}', '{reader}', umid, 'enrolled')
              FROM pg_user_mappings WHERE srvname = 'reader' AND usename = '{reader}';
        """)

        face = {
            "bound": "SELECT score FROM published ORDER BY score",
            "unbound": "SELECT score FROM unpinned ORDER BY score",
            "managed": f"SET ROLE {reader}; SELECT score FROM managed ORDER BY score",
            # a managed COUNT plans from the manifests and opens its own task
            "count": f"SET ROLE {reader}; SELECT count(*) FROM managed",
        }

        def control(name):
            for which, statement in face.items():
                expected = ["4"] if which == "count" else rows
                assert sql(db, statement).splitlines() == expected, (name, which)

        control("before")

        @contextmanager
        def absent(*paths):
            saved = [(path, objects.pop(path)) for path in paths]
            try:
                yield
            finally:
                objects.update(saved)

        outcomes, messages = {}, []

        def check(name, sqlstate, requested, *words, any_of=None):
            """The statement of face `name.split('/')[0]` fails with
            `sqlstate`, its message names `words`, and the origin saw exactly
            the GETs `requested`, in that order. With `any_of` it saw one
            request more, for a path in `any_of`, and that path is returned."""
            which = name.split("/")[0]
            mark = len(calls)
            error = refused(db, face[which], sqlstate, *words).splitlines()[0]
            assert all(method == "GET" for method, _ in calls[mark:]), calls[mark:]
            made = [path for _, path in calls[mark:]]
            if any_of is None:
                assert made == requested, (name, made)
            else:
                assert (made[:len(requested)] == requested and len(made) == len(requested) + 1
                        and made[-1] in any_of), (name, made)
            outcomes.setdefault(which, {})[name.split("/", 1)[1]] = sqlstate
            messages.append(error)
            return made[-1]

        # A bound scan start observes, then plans. The observation is its
        # own step: an absent metadata object is a failed observation
        # (0A000) and opens nothing else. An absent manifest list or
        # manifest is a lost held object (LD001). A pointer outside the
        # approved root is refused before any object is requested. The data
        # file is opened by the scan's task: one the store does not have is
        # a lost object too (LD001), while one the provider refuses keeps
        # the task's I/O failure (58030), an unknown state of the object.
        with absent(listing):
            check("bound/absent-manifest-list", "LD001", [route, metadata, listing],
                  "could not resolve bound scan", "object not found")
        with absent(*manifests):
            data_manifest = check("bound/absent-manifest", "LD001", [route, metadata, listing],
                                  "could not resolve bound scan", "object not found", any_of=manifests)
        with absent(metadata):
            check("bound/absent-metadata", "0A000", [route, metadata],
                  "could not resolve bound scan", "object not found")
        pointer[0] = f"s3://warehouse/elsewhere/{db}/metadata.json"
        check("bound/pointer-outside-root", "42501", [route],
              "could not resolve bound scan", "outside the approved table root")
        pointer[0] = anchor
        refusals[metadata] = 403
        check("bound/provider-refused-metadata", "08000", [route, metadata],
              "could not resolve bound scan")
        del refusals[metadata]
        with absent(parquet):
            check("bound/absent-data-file", "LD001",
                  [route, metadata, listing, data_manifest, parquet], "could not open task 0",
                  "object not found")
        refusals[parquet] = 403
        check("bound/provider-refused-data-file", "58030",
              [route, metadata, listing, data_manifest, parquet], "could not open task 0")
        del refusals[parquet]

        # An unbound scan start has no binding and no retention outcome: an
        # absent object is an unknown object state (08000) on either step. A
        # statement reads the table twice, for the planner's statistics and
        # for the executor's scan. A backend asks the catalog's configuration
        # once; the executor starts from the pointer the planner received and
        # asks for it afresh only when its target cannot be read or the
        # table cannot be planned from it.
        config = "/v1/config?warehouse=smoke"
        with absent(listing):
            mark = len(calls)
            sql(db, "EXPLAIN SELECT score FROM unpinned")
            assert [path for _, path in calls[mark:]] == [config, route, metadata, listing], calls[mark:]
            check("unbound/absent-manifest-list", "08000",
                  [config, route, metadata, listing, metadata, listing, route, listing],
                  "could not plan scan")
        with absent(metadata):
            check("unbound/absent-metadata", "08000",
                  [config, route, metadata, metadata, route, metadata], "could not plan scan")

        def lost(name, statement, *words, sqlstate="LD001"):
            """`statement` fails with `sqlstate` after asking for the data
            file, and writes nothing. The requests before it are not pinned."""
            mark = len(calls)
            error = refused(db, statement, sqlstate, *words).splitlines()[0]
            assert all(method == "GET" for method, _ in calls[mark:]), calls[mark:]
            assert calls[mark:][-1] == ("GET", parquet), (name, calls[mark:])
            which, case = name.split("/", 1)
            outcomes.setdefault(which, {})[case] = sqlstate
            messages.append(error)

        # The task open has no binding to ask: the table's metadata names the
        # file, so its absence is a lost object for an unbound scan as well.
        # ANALYZE of a foreign table opens the same tasks.
        with absent(parquet):
            lost("unbound/absent-data-file", face["unbound"], "could not open task 0", "object not found")
            for which, table in (("bound", "published"), ("unbound", "unpinned")):
                lost(f"{which}/analyze-absent-data-file", f"ANALYZE {table}",
                     "ANALYZE could not open task 0", "object not found")
        refusals[parquet] = 403
        lost("unbound/provider-refused-data-file", face["unbound"], "could not open task 0", sqlstate="58030")
        lost("bound/analyze-provider-refused-data-file", "ANALYZE published",
             "ANALYZE could not open task 0", sqlstate="22000")
        del refusals[parquet]

        # A managed cut observes before it certifies, selects and plans, and
        # its COUNT takes the same steps. The observation rule holds there,
        # and none of them reports a lost object: planning over an absent
        # manifest list or manifest fails the plan. The task open does, as an
        # FDW scan's does.
        for which in ("managed", "count"):
            with absent(metadata):
                check(f"{which}/absent-metadata", "0A000", [route, metadata],
                      "could not observe the enrolled catalog", "object not found")
            with absent(listing):
                check(f"{which}/absent-manifest-list", "55000", [route, metadata, listing],
                      "could not plan the selected pin")
            with absent(*manifests):
                check(f"{which}/absent-manifest", "55000", [route, metadata, listing],
                      "could not plan the selected pin", any_of=manifests)
            with absent(parquet):
                check(f"{which}/absent-data-file", "LD001",
                      [route, metadata, listing, data_manifest, parquet], "could not open",
                      "object not found")
            refusals[parquet] = 403
            check(f"{which}/provider-refused-data-file", "58030",
                  [route, metadata, listing, data_manifest, parquet], "could not open")
            del refusals[parquet]

        # The observe step's own refusals. A pointer outside the approved
        # root and a catalog that refuses the table are denied (42501) before
        # any object is requested; a provider that refuses the metadata
        # object itself is an I/O failure, not a denial.
        pointer[0] = f"s3://warehouse/elsewhere/{db}/metadata.json"
        check("managed/pointer-outside-root", "42501", [route],
              "could not observe the enrolled catalog", "outside the approved table root")
        pointer[0] = anchor
        refusals[metadata] = 403
        check("managed/provider-refused-metadata", "0A000", [route, metadata],
              "could not observe the enrolled catalog", "could not read scoped object")
        del refusals[metadata]
        refusals[route] = 403
        check("managed/catalog-refused", "42501", [route], "could not observe the enrolled catalog")
        del refusals[route]

        control("after")

        # The two condition names are registered: a handler can name them,
        # and each resolves to its own code.
        sql(db, """
            CREATE FUNCTION raised_code(name text) RETURNS text LANGUAGE plpgsql AS $$
                DECLARE code text;
                BEGIN
                    RAISE EXCEPTION 'probe' USING ERRCODE = name;
                EXCEPTION
                    WHEN retention_lost OR retention_unproved THEN
                        GET STACKED DIAGNOSTICS code = RETURNED_SQLSTATE;
                        RETURN code;
                END $$;
        """)
        names = {name: sql(db, f"SELECT raised_code('{name}')")
                 for name in ("retention_lost", "retention_unproved")}
        assert names == {"retention_lost": "LD001", "retention_unproved": "LD000"}, names

        writes = [call for call in calls if call[0] not in {"GET", "HEAD"}]
        assert not writes, writes
        print(json.dumps({"case": "absent-object-read-outcomes", "pin": str(V3_PARENT), "rows": rows,
                          "faces": outcomes, "messages": messages, "condition_names": names,
                          "origin_writes": len(writes)}, sort_keys=True), flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the read outcome check requires Python assertions")
    db = "read_outcome_" + uuid4().hex[:12]
    reader = db + "_reader"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        sql(db, f"CREATE ROLE {reader}")
        with TemporaryDirectory() as directory:
            exercise(db, reader, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        sql("postgres", f"DROP ROLE IF EXISTS {reader}")
