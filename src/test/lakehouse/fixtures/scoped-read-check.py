"""Exercise a bound S3 read with an independent catalog and object recorder."""
import argparse
import contextlib
import gzip
import http.client
import http.server
from importlib import import_module
import json
import os
import pathlib
import queue
import re
import secrets
import select
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid

from publication_fixture import PSQL, sql

trino = import_module("stock-fdw-check").trino


@contextlib.contextmanager
def recorder(callback, response_hold=None, *, record_post=False, record_all_methods=False):
    class Handler(http.server.BaseHTTPRequestHandler):
        def __getattr__(self, name):
            # BaseHTTPRequestHandler looks up do_<verb> before dispatch. An
            # auditing callback must see even an unknown verb before rejection.
            if record_all_methods and name.startswith("do_"):
                return self.respond
            raise AttributeError(name)

        def do_GET(self):
            self.respond()

        def do_HEAD(self):
            self.respond()

        def respond(self):
            hold = response_hold() if response_hold else None
            status, headers, data = callback(self.command, self.path, self.headers)
            if hold and hold("headers", self.connection):
                return
            self.send_response(status)
            for name, value in headers:
                if name.lower() not in ("connection", "transfer-encoding"):
                    self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                if hold and hold("body", self.connection):
                    return
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    # A client enforcing a response-size limit can close
                    # the connection immediately after reading the headers.
                    pass

        def log_message(self, *_args):
            pass

    if record_post:
        Handler.do_POST = Handler.respond
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def catalog_identity(namespace, table="events"):
    # Only this fixture enrolls from a freshly created fixture table. Real
    # deployments take these values from their independent enrollment record.
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    with urllib.request.urlopen(catalog + "/v1/config?warehouse=smoke", timeout=10) as response:
        config = json.load(response)
    prefix = (config.get("defaults", {}) | config.get("overrides", {})).get("prefix", "")
    route = f'/v1/{prefix + "/" if prefix else ""}namespaces/{namespace}/tables/{table}'
    with urllib.request.urlopen(catalog + route, timeout=10) as response:
        return prefix, route, json.load(response)


def upstream(address, method, path, headers):
    with contextlib.closing(http.client.HTTPConnection(address, timeout=10)) as conn:
        conn.request(method, path, headers=headers)
        response = conn.getresponse()
        return response.status, response.getheaders(), response.read()


def check_catalog_cancel(db, phase, query, expected, state, catalog_requests, object_requests, route):
    entered, disconnected = threading.Event(), threading.Event()
    object_requests_at_retry = []
    close_deadline = 0.0

    def remaining():
        return max(0, close_deadline - time.monotonic())

    def hold(current_phase, connection):
        if entered.is_set():
            if current_phase == "headers":
                object_requests_at_retry.append(list(object_requests))
            return False
        if current_phase != phase:
            return False
        entered.set()
        readable, _, _ = select.select([connection], [], [], remaining())
        if readable:
            try:
                closed = connection.recv(1, socket.MSG_PEEK) == b""
            except ConnectionResetError:
                closed = True
            if closed:
                if remaining():
                    disconnected.set()
                return True
        return False

    catalog_requests.clear()
    object_requests.clear()
    state["catalog_hold"] = hold
    app = f"catalog_cancel_{phase}_{db[-12:]}"
    first = rf"""
        BEGIN;
        SELECT pg_backend_pid();
        SAVEPOINT before_read;
        \set ON_ERROR_STOP off
        {query};
        \echo :SQLSTATE
        \set ON_ERROR_STOP on
    """
    retry = f"""
        ROLLBACK TO before_read;
        SELECT pg_backend_pid();
        {query};
        ROLLBACK;
    """
    with subprocess.Popen(
        PSQL + ["-d", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, env=os.environ | {"PGAPPNAME": app},
    ) as worker:
        try:
            # Start before submitting SQL so work in the recorder cannot
            # make the HTTP client's four-second timeout look like a cancel.
            close_deadline = time.monotonic() + 3
            worker.stdin.write(first)
            worker.stdin.flush()
            assert entered.wait(remaining()), f"no held catalog {phase}"
            assert catalog_requests == [("GET", route)] and not object_requests, (
                catalog_requests, object_requests
            )
            pid = sql(db, f"SELECT pid FROM pg_stat_activity WHERE application_name = '{app}'")
            start = time.monotonic()
            assert sql(db, f"SELECT pg_cancel_backend({int(pid)})") == "t"
            assert disconnected.wait(remaining()), (
                f"held catalog {phase} connection did not close before the deadline and retry"
            )
            elapsed_ms = (time.monotonic() - start) * 1000
            worker.stdin.write(retry)
            worker.stdin.close()
            worker.stdin = None
            stdout, stderr = worker.communicate(timeout=12)
            assert worker.returncode == 0 and "ERROR:  57014:" in stderr, stderr
            assert stdout.splitlines() == [pid, "57014", pid, expected], stdout
            assert catalog_requests == [("GET", route)] * 2, catalog_requests
            assert object_requests_at_retry == [[]], object_requests_at_retry
        finally:
            state.pop("catalog_hold")
            if worker.poll() is None:
                worker.kill()
    print(json.dumps({"case": "inflight-catalog-cancel", "phase": phase, "sqlstate": "57014",
                      "elapsed_ms": round(elapsed_ms, 1), "retry_result": expected}), flush=True)


def exercise(db, parent, child, prefix, route, enrolled):
    metadata_location = enrolled["metadata-location"]
    metadata = enrolled["metadata"]
    table_uuid = metadata["table-uuid"]
    root = metadata["location"]
    assert root.startswith("s3://") and metadata_location.startswith(root + "/")
    root_path = "/" + root.removeprefix("s3://")
    metadata_path = "/" + metadata_location.removeprefix("s3://")
    object_requests = []
    catalog_requests = []
    redirect_requests = []
    state = {"case": "allowed"}
    # Include valid JSON above the scoped wire and expansion budgets.
    padding = "x" * (8 * 1024 * 1024)

    def redirect_target(method, path, _headers):
        redirect_requests.append((method, path))
        return 403, [], b""

    catalog_refusals = {
        "catalog-hidden-or-missing": (404, "42P01"),
        "catalog-unauthenticated": (401, "42501"),
        "catalog-forbidden": (403, "42501"),
        "catalog-damaged-publication": (500, "08000"),
        "catalog-unavailable": (503, "08000"),
    }
    schema_refusals = ("ambiguous-schema", "unknown-pin-schema", "added-default-schema",
                       "promoted-column-schema")
    # a snapshot whose schema dropped a column, alone or with a newer column
    # under the dropped name: read while no equality delete names the column
    dropped_reads = ("dropped-key-schema", "dropped-name-reused-schema")

    with recorder(redirect_target) as forbidden:
        def catalog_response(method, path, _headers):
            catalog_requests.append((method, path))
            if method != "GET" or path != route:
                return 404, [], b""
            case = state["case"]
            if case == "warm-then-sibling" and len(catalog_requests) == 2:
                state["warm_requests"] = len(object_requests)
                case = "sibling-metadata"
            if case == "catalog-redirect":
                return 307, [("Location", forbidden + route)], b""
            result = enrolled | {"config": {"s3.endpoint": forbidden, "s3.region": "wrong"}}
            if case in catalog_refusals:
                # An error status wins over a plausible pointer in the body.
                return catalog_refusals[case][0], [], json.dumps(result).encode()
            if case == "sibling-metadata":
                result["metadata-location"] = root + "-old/metadata/invalid.metadata.json"
            if case == "oversized-catalog":
                result["metadata"] = result["metadata"] | {"fixture-padding": padding}
            body = json.dumps(result).encode()
            return 200, [("Content-Type", "application/json"), ("Content-Length", str(len(body)))], body

        def object_response(method, path, headers):
            object_requests.append((method, path))
            if not path.startswith(root_path + "/"):
                return 403, [], b""
            case = state["case"]
            if path == metadata_path:
                if case == "storage-redirect":
                    return 307, [("Location", forbidden + metadata_path)], b""
                if case in ("changed-uuid", "changed-root", "sibling-manifest-list", "oversized-gzip",
                            "parquet-rename", "parquet-wrong-id", "evolved-parquet-wrong-id", "duplicate-pin",
                            *dropped_reads, *schema_refusals):
                    body = json.loads(json.dumps(metadata))
                    if case == "changed-uuid":
                        body["table-uuid"] = str(uuid.uuid4())
                    elif case == "changed-root":
                        body["location"] = root + "-old"
                    elif case == "sibling-manifest-list":
                        for snap in body["snapshots"]:
                            snap["manifest-list"] = root + "-old/metadata/invalid.avro"
                    elif case in ("parquet-rename", "parquet-wrong-id"):
                        current = next(schema for schema in body["schemas"]
                                       if schema["schema-id"] == body["current-schema-id"])
                        field = next(field for field in current["fields"] if field["name"] == "id")
                        if case == "parquet-rename":
                            field["name"] = "renamed_id"
                        else:
                            field["id"] = body["last-column-id"] + 1
                    elif case in (*schema_refusals, *dropped_reads, "evolved-parquet-wrong-id",
                                  "duplicate-pin"):
                        old_id = body["current-schema-id"]
                        old_schema = next(schema for schema in body["schemas"]
                                          if schema["schema-id"] == old_id)
                        new_id = max(schema["schema-id"] for schema in body["schemas"]) + 1
                        if case == "evolved-parquet-wrong-id":
                            body["last-column-id"] += 1
                            next(field for field in old_schema["fields"]
                                 if field["name"] == "id")["id"] = body["last-column-id"]
                        fields = [field | {"name": "renamed_id"} if field["name"] == "id" else field
                                  for field in old_schema["fields"]]
                        if case == "added-default-schema":
                            body["last-column-id"] += 1
                            fields.append({"name": "units", "id": body["last-column-id"],
                                           "required": False, "type": "long", "initial-default": 9})
                        elif case in dropped_reads:
                            # the snapshot's schema dropped the column its rows
                            # were deleted by
                            fields = [field for field in fields if field["name"] != "seq"]
                            if case == "dropped-name-reused-schema":
                                # … and named a new column alike: a delete keyed
                                # on the dropped one could not be told from it
                                body["last-column-id"] += 1
                                fields.append({"name": "seq", "id": body["last-column-id"],
                                               "required": False, "type": "int"})
                        elif case == "promoted-column-schema":
                            fields = [field | {"type": "long"} if field["name"] == "seq" else field
                                      for field in fields]
                        body["schemas"].append(old_schema | {"schema-id": new_id, "fields": fields})
                        body["current-schema-id"] = new_id
                        tested_pin = parent if case == "evolved-parquet-wrong-id" else child
                        pinned = next(snap for snap in body["snapshots"] if snap["snapshot-id"] == tested_pin)
                        if case == "ambiguous-schema":
                            pinned.pop("schema-id", None)
                        elif case == "duplicate-pin":
                            body["snapshots"].append(pinned | {"schema-id": new_id})
                        else:
                            pinned["schema-id"] = new_id + 1 if case == "unknown-pin-schema" else new_id
                    else:
                        body["fixture-padding"] = padding
                    data = json.dumps(body).encode()
                    if case == "oversized-gzip":
                        data = gzip.compress(data)
                    reply_headers = [("Content-Length", str(len(data))),
                                     ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
                                     ("ETag", '"test"')]
                    if headers.get("Range"):
                        assert headers["Range"].startswith("bytes=0-")
                        assert int(headers["Range"].removeprefix("bytes=0-")) >= len(data) - 1
                        reply_headers.append(("Content-Range", f"bytes 0-{len(data) - 1}/{len(data)}"))
                        return 206, reply_headers, data
                    return 200, reply_headers, data

            # Preserve the Host and signed S3 headers so the store sees the
            # original request.
            return upstream("127.0.0.1:9000", method, path, dict(headers))

        with (recorder(catalog_response, lambda: state.get("catalog_hold")) as catalog,
              recorder(object_response) as storage):
            sql(db, f"""
                CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{catalog}', warehouse 'smoke', s3_endpoint '{storage}',
                     s3_region 'us-east-1', catalog_prefix '{prefix}',
                     expected_table_uuid '{table_uuid}', storage_root '{root}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                CREATE FOREIGN TABLE parent_rows(id bigint) SERVER enrolled
                    OPTIONS (table '{db}.events', snapshot_id '{parent}');
                CREATE FOREIGN TABLE child_rows(id bigint) SERVER enrolled
                    OPTIONS (table '{db}.events', snapshot_id '{child}');
                CREATE FOREIGN TABLE renamed_rows(renamed_id bigint) SERVER enrolled
                    OPTIONS (table '{db}.events', snapshot_id '{child}');
                CREATE FOREIGN TABLE no_pin(id bigint) SERVER enrolled
                    OPTIONS (table '{db}.events');
                CREATE FOREIGN TABLE absent_pin(id bigint) SERVER enrolled
                    OPTIONS (table '{db}.events', snapshot_id '-1');
            """)
            for name, expected in (("parent_rows", "10\n20\n20\n30"),
                                   ("child_rows", "10\n20\n30")):
                catalog_requests.clear()
                object_requests.clear()
                actual = sql(db, f"SELECT id FROM {name} ORDER BY id")
                assert actual == expected, (name, actual)
                # read-binding servers keep the exact single-session
                # request choreography (fdw_plan.c skips plan-time sizing
                # for bound servers precisely so these scope proofs stay
                # per-request scripted)
                assert catalog_requests == [("GET", route)], catalog_requests
                assert object_requests and all(
                    path.startswith(root_path + "/") for _, path in object_requests
                ), object_requests
                assert object_requests.count(("GET", metadata_path)) == 1, object_requests
                print(f"{name}: {len(object_requests)} scoped storage requests", flush=True)

            # Two bound scans of one pinned table in one statement share the
            # statement's handle (spec 23 §4; module 06b, 2026-12-12). A
            # self-join admits each scan (two catalog requests and the
            # metadata objects of each) and reads every data file once: its
            # data requests are one scan's. With the setting off it reads them
            # twice. A bare count(*) answers from the manifest, so both
            # statements sum: the scans read.
            parquet = lambda requests: sorted(request for request in requests
                                              if request[1].endswith(".parquet"))
            catalog_requests.clear()
            object_requests.clear()
            joined = sql(db, "SELECT sum(a.id) FROM parent_rows a JOIN parent_rows b ON a.id = b.id")
            # ids 10, 20, 20 and 30: 1 + 2 x 2 + 1 equal pairs, 10 + 4 x 20 + 30
            assert joined == "120", joined
            assert catalog_requests == [("GET", route)] * 2, catalog_requests
            assert object_requests.count(("GET", metadata_path)) == 2, object_requests
            join_parquet = parquet(object_requests)
            catalog_requests.clear()
            object_requests.clear()
            single = sql(db, "SELECT sum(id) FROM parent_rows")
            assert single == "80", single
            single_parquet = parquet(object_requests)
            catalog_requests.clear()
            object_requests.clear()
            off = sql(db, "SET lakehouse.reuse_scope = off; "
                      "SELECT sum(a.id) FROM parent_rows a JOIN parent_rows b ON a.id = b.id; "
                      "RESET lakehouse.reuse_scope")
            assert off == joined, off
            off_parquet = parquet(object_requests)
            assert single_parquet and join_parquet == single_parquet, (join_parquet, single_parquet)
            assert off_parquet == sorted(single_parquet * 2), (off_parquet, single_parquet)
            print(f"two bound scans of one table: {len(join_parquet)} data requests in one "
                  f"statement, {len(off_parquet)} with the setting off", flush=True)

            check_catalog_cancel(db, "headers", "SELECT array_agg(id ORDER BY id) FROM parent_rows",
                                 "{10,20,20,30}", state, catalog_requests, object_requests, route)
            explain = sql(db, "EXPLAIN (FORMAT JSON) SELECT count(*) FROM parent_rows")
            assert '"Lakehouse count": "resolved on demand"' in explain, explain
            check_catalog_cancel(db, "body", "SELECT count(*) FROM parent_rows", "4",
                                 state, catalog_requests, object_requests, route)

            # Keep the pin and its original Trino-written files fixed. The
            # single-schema observation names the same physical field by ID.
            state["case"] = "parquet-rename"
            actual = sql(db, "SELECT renamed_id FROM renamed_rows WHERE renamed_id >= 20 ORDER BY renamed_id")
            assert actual == "20\n30", actual
            state["case"] = "parquet-wrong-id"
            sql(db, "SELECT id FROM child_rows", error="58030")
            print(json.dumps({"case": "parquet-field-id", "pin": child,
                              "renamed_rows": [20, 30], "missing_id": "58030"}), flush=True)

            state["case"] = "evolved-parquet-wrong-id"
            # The parent has no deletes, so COUNT can bypass the footer if
            # it relies on the manifest alone.
            sql(db, "SELECT count(*) FROM parent_rows", error="58030")
            print(json.dumps({"case": "evolved-count-missing-field-id", "pin": parent,
                              "sqlstate": "58030"}), flush=True)

            state["case"] = "warm-then-sibling"
            catalog_requests.clear()
            object_requests.clear()
            actual = sql(db, """
                SET plan_cache_mode = force_generic_plan;
                PREPARE warm AS SELECT array_agg(id ORDER BY id) FROM child_rows;
                EXECUTE warm;
                DO $check$ BEGIN
                    EXECUTE 'EXECUTE warm';
                    RAISE EXCEPTION 'reused plan accepted a sibling metadata path';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END $check$;
            """)
            assert actual == "{10,20,30}", actual
            assert catalog_requests == [("GET", route)] * 2, catalog_requests
            assert len(object_requests) == state["warm_requests"] > 0, object_requests
            print("generic prepared scan warmed allowed objects, then refused sibling before IO",
                  flush=True)

            for case, sqlstate, expect_metadata in (
                *((case, sqlstate, False) for case, (_, sqlstate) in catalog_refusals.items()),
                ("sibling-metadata", "42501", False),
                ("changed-uuid", "55000", True),
                ("changed-root", "55000", True),
                ("duplicate-pin", "08000", True),
                *((case, "0A000", True) for case in schema_refusals),
                ("sibling-manifest-list", "42501", True),
                ("catalog-redirect", "08000", False),
                ("storage-redirect", "08000", True),
                ("oversized-catalog", "08000", False),
                ("oversized-gzip", "08000", True),
            ):
                state["case"] = case
                catalog_requests.clear()
                object_requests.clear()
                sql(db, "SELECT id FROM child_rows", error=sqlstate)
                assert catalog_requests == [("GET", route)], (case, catalog_requests)
                expected = [("GET", metadata_path)] if expect_metadata else []
                assert object_requests == expected, (case, object_requests)
                if (case.startswith("oversized-") or case in catalog_refusals
                        or case in schema_refusals or case == "duplicate-pin"):
                    print(json.dumps({"case": case, "sqlstate": sqlstate, "pins": [str(parent), str(child)],
                                      "catalog_calls": len(catalog_requests), "object_calls": len(object_requests)},
                                     sort_keys=True), flush=True)

            # A snapshot whose schema dropped a column its files still carry
            # is read (module 06b): the column is nobody's projection, and
            # the rows are the pin's (the rewritten schema renames id as the
            # other schema cases do, hence renamed_rows).  A newer column
            # under the dropped name changes nothing: no equality delete
            # names the dropped column, so nothing is carried for it.
            for case in dropped_reads:
                state["case"] = case
                catalog_requests.clear()
                object_requests.clear()
                actual = sql(db, "SELECT renamed_id FROM renamed_rows ORDER BY renamed_id")
                assert actual == "10\n20\n30", (case, actual)
                assert catalog_requests == [("GET", route)], (case, catalog_requests)
                assert object_requests.count(("GET", metadata_path)) == 1, (case, object_requests)
                print(json.dumps({"case": case, "rows": actual.splitlines(),
                                  "pins": [str(parent), str(child)],
                                  "catalog_calls": len(catalog_requests),
                                  "object_calls": len(object_requests)}, sort_keys=True), flush=True)

            state["case"] = "allowed"
            catalog_requests.clear()
            object_requests.clear()
            sql(db, "SELECT id FROM no_pin", error="0A000")
            assert not catalog_requests and not object_requests

            # Planning never contacts the origin of a scoped attachment, under
            # dynamic statistics either (module 06d): the plan is made on the
            # recorded estimates, and no catalog or object request is made.
            catalog_requests.clear()
            object_requests.clear()
            sql(db, "SET lakehouse.stats_source = 'dynamic'; EXPLAIN SELECT id FROM child_rows")
            assert not catalog_requests, catalog_requests
            assert not object_requests, object_requests
            sql(db, "SELECT id FROM absent_pin", error="22023")
            assert catalog_requests == [("GET", route)], catalog_requests
            assert object_requests == [("GET", metadata_path)], object_requests

            # Scope belongs to the server owner. A foreign-table option
            # cannot narrow or expand the enrolled authority.
            sql(db, f"ALTER FOREIGN TABLE child_rows OPTIONS (ADD storage_root '{root}')",
                error="HV00D")
            if sql(db, "SELECT count(*) FROM pg_am WHERE amname='lakehouse'") == "1":
                sql(db, f"""
                    CREATE TABLE managed(id bigint) USING lakehouse;
                    SELECT lakehouse.attach_table('managed'::regclass, '{db}.events', 'enrolled');
                """)
                catalog_requests.clear()
                object_requests.clear()
                sql(db, "SELECT id FROM managed", error="0A000")
                assert not catalog_requests and not object_requests

            assert not redirect_requests, redirect_requests
            print(f"pins {parent}, {child}: exact rows and bound read refusals verified", flush=True)


@contextlib.contextmanager
def login(db, role, env=None):
    # Keep the backend and its prepared statements while the admin uses a
    # separate local connection for mapping rotation and revocation.
    with subprocess.Popen(
        PSQL + ["-w", "-d", db, "-U", role, "-v", "ON_ERROR_STOP=off", "-v", "VERBOSITY=terse"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, bufsize=1, env=env,
    ) as psql:
        lines = queue.SimpleQueue()
        marker = "scoped-check-" + uuid.uuid4().hex

        def collect():
            for line in psql.stdout:
                lines.put(line.rstrip("\n"))
            lines.put(None)

        thread = threading.Thread(target=collect, daemon=True)
        thread.start()

        def run(statement, sqlstate="00000"):
            psql.stdin.write(f"{statement.rstrip(';')};\n\\echo {marker} :SQLSTATE\n")
            psql.stdin.flush()
            output = []
            while True:
                line = lines.get(timeout=35)
                assert line is not None, (role, output)
                if line.startswith(marker + " "):
                    assert line == f"{marker} {sqlstate}", (role, output, line)
                    break
                output.append(line)
            if sqlstate != "00000":
                assert output and output[0].startswith("ERROR:"), (role, output)
                return []
            return output

        try:
            if env is not None:
                protocol, = run("SELECT version FROM pg_stat_ssl WHERE pid = pg_backend_pid() AND ssl "
                                "AND system_user = 'scram-sha-256:' || current_user")
                assert protocol.startswith("TLS"), (role, protocol)
                print(json.dumps({"check": "tenant_transport", "protocol": protocol,
                                  "auth": "scram-sha-256", "sslmode": env["PGSSLMODE"]}), flush=True)
            yield run
        finally:
            psql.stdin.close()
            try:
                psql.wait(timeout=5)
            except subprocess.TimeoutExpired:
                psql.kill()
                psql.wait(timeout=5)
            thread.join(timeout=5)


def tenant_roles(db):
    return f"{db}_a", f"{db}_b"


def check_tls_login(db, role, env):
    # Pin the libpq failure to the intended cause before running positive reads.
    for patch, expected in (
        ({"PGHOST": "wrong-name.invalid"}, "does not match host name"),
        ({"PGPASSWORD": secrets.token_hex(24)}, "password authentication failed"),
        ({"PGSSLMODE": "disable", "PGCHANNELBINDING": "disable"}, "no pg_hba.conf entry"),
    ):
        result = subprocess.run(
            PSQL + ["-w", "-d", db, "-U", role, "-c", "SELECT 1"],
            env=env | patch, capture_output=True, text=True, timeout=10,
        )
        if result.returncode == 0 or expected not in result.stderr:
            raise AssertionError(f"missing TLS login refusal for {expected}")


def exercise_tenants(db, parent, child, sibling, primary, secondary, tls_root):
    role_a, role_b = tenant_roles(db)
    prefix, route_a, table_a = primary
    prefix_b, route_b, table_b = secondary
    assert prefix == prefix_b
    root_a, root_b = [table["metadata"]["location"] for table in (table_a, table_b)]
    assert root_a == f"s3://warehouse/scope-a/{db}", root_a
    assert root_b == f"s3://warehouse/scope-a-old/{db}", root_b
    assert table_a["metadata"]["table-uuid"] != table_b["metadata"]["table-uuid"]
    path_a, path_b = ["/" + root.removeprefix("s3://") + "/" for root in (root_a, root_b)]
    metadata_a, metadata_b = [
        "/" + table["metadata-location"].removeprefix("s3://") for table in (table_a, table_b)
    ]
    assert metadata_a.startswith(path_a) and metadata_b.startswith(path_b)
    key_a, key_b, key_rotated = "scope-a", "scope-b", "scope-a-rotated"
    tokens = {route_a: (key_a, key_rotated), route_b: (key_b,)}
    catalog_requests, object_requests = [], []
    return_sibling = False
    store_address = os.getenv("SCOPED_READ_STORE_ADDR", "127.0.0.1:9000")

    def catalog_response(method, path, headers):
        token = headers.get("Authorization", "").removeprefix("Bearer ")
        catalog_requests.append((method, path, token))
        if method != "GET" or token not in tokens.get(path, ()):
            return 403, [], b""
        # The local Lakekeeper profile has no auth. The recorder enforces its
        # per-route token contract and forwards actual Lakekeeper responses.
        upstream_path = route_b if return_sibling and path == route_a else path
        return upstream("127.0.0.1:8181", method, "/catalog" + upstream_path, {})

    def object_response(method, path, headers):
        # Do not enforce storage grants in this recorder. SeaweedFS evaluates
        # the original SigV4 signature and prefix policy independently.
        credential = re.search(r"\bCredential=([^/ ]+)", headers.get("Authorization", ""))
        key = credential[1] if credential else None
        response = upstream(store_address, method, path, dict(headers))
        object_requests.append((key, path, response[0], len(response[2])))
        return response

    def check(name, session, statement, pin, rows, *, route=None, token=None,
              key=None, path=None, sqlstate="00000", denied_object=None):
        catalog_requests.clear()
        object_requests.clear()
        started = time.monotonic()
        actual = session(statement, sqlstate)
        duration_ms = round((time.monotonic() - started) * 1000, 3)
        assert actual == rows, (name, actual, rows)
        catalog_expected = [("GET", route, token)] if route else []
        assert catalog_requests == catalog_expected, (name, catalog_requests)
        if denied_object:
            assert [(k, p, s) for k, p, s, _ in object_requests] == [
                (key, denied_object, 403)], (name, object_requests)
        elif path:
            assert object_requests and all(
                observed_key == key and observed_path.startswith(path) and status in (200, 206)
                for observed_key, observed_path, status, _ in object_requests
            ), (name, object_requests)
        else:
            assert not object_requests, (name, object_requests)
        print(json.dumps({
            "case": name, "snapshot_id": str(pin),
            "rows": [int(row) for row in actual[0].strip("{}").split(",")] if actual else [],
            "sqlstate": sqlstate,
            "samples": 1, "duration_ms": duration_ms, "catalog_calls": len(catalog_requests),
            "object_calls": len(object_requests), "object_bytes": sum(
                size for _, _, status, size in object_requests if status in (200, 206)),
            "provider_forbidden": sum(status == 403 for _, _, status, _ in object_requests),
            "forbidden_root_calls": sum(not path or not p.startswith(path)
                                        for _, p, _, _ in object_requests),
            "mapping_key": key, "catalog_token": token,
        }, sort_keys=True), flush=True)

    with recorder(catalog_response) as catalog, recorder(object_response) as storage:
        login_env = {}
        for role in (role_a, role_b):
            if tls_root:
                password = secrets.token_hex(24)
                sql(db, f"SET password_encryption='scram-sha-256'; CREATE ROLE {role} LOGIN PASSWORD '{password}'")
                login_env[role] = dict(
                    os.environ, PGHOST="localhost", PGHOSTADDR="127.0.0.1", PGSSLMODE="verify-full",
                    PGSSLROOTCERT=tls_root, PGREQUIREAUTH="scram-sha-256", PGCHANNELBINDING="require",
                    PGGSSENCMODE="disable", PGPASSWORD=password, PGCONNECT_TIMEOUT="5", LC_ALL="C",
                )
            else:
                sql(db, f"CREATE ROLE {role} LOGIN")
                login_env[role] = None
        if tls_root:
            check_tls_login(db, role_a, login_env[role_a])

        for server, table, root, role, key in (
            ("tenant_a", table_a, root_a, role_a, key_a),
            ("tenant_b", table_b, root_b, role_b, key_b),
        ):
            sql(db, f"""
                CREATE SERVER {server} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{catalog}', warehouse 'smoke', s3_endpoint '{storage}',
                     s3_region 'us-east-1', catalog_prefix '{prefix}',
                     expected_table_uuid '{table["metadata"]["table-uuid"]}', storage_root '{root}');
                GRANT USAGE ON FOREIGN SERVER {server} TO {role};
                CREATE USER MAPPING FOR {role} SERVER {server} OPTIONS
                    (token '{key}', s3_access_key '{key}', s3_secret_key '{key}-password');
            """)

        sql(db, f"""
            CREATE FOREIGN TABLE tenant_parent(id bigint) SERVER tenant_a
                OPTIONS (table '{db}.events', snapshot_id '{parent}');
            CREATE FOREIGN TABLE tenant_child(id bigint) SERVER tenant_a
                OPTIONS (table '{db}.events', snapshot_id '{child}');
            CREATE FOREIGN TABLE tenant_sibling(id bigint) SERVER tenant_b
                OPTIONS (table '{db}.events_old', snapshot_id '{sibling}');
            GRANT SELECT ON tenant_parent, tenant_child TO {role_a}, {role_b};
            GRANT SELECT ON tenant_sibling TO {role_b};
            CREATE VIEW owner_parent AS SELECT id FROM tenant_parent;
            CREATE VIEW invoker_parent WITH (security_invoker=true) AS SELECT id FROM tenant_parent;
            ALTER VIEW owner_parent OWNER TO {role_a};
            ALTER VIEW invoker_parent OWNER TO {role_a};
            GRANT SELECT ON owner_parent, invoker_parent TO {role_b};
            CREATE VIEW owner_sibling AS SELECT id FROM tenant_sibling;
            ALTER VIEW owner_sibling OWNER TO {role_b};
            GRANT SELECT ON owner_sibling TO {role_a};
        """)

        with login(db, role_a, login_env[role_a]) as a, login(db, role_b, login_env[role_b]) as b:
            who = "SELECT session_user || ':' || current_user || ':' || pg_backend_pid()"
            login_a, = a(who)
            login_b, = b(who)
            assert login_a.startswith(f"{role_a}:{role_a}:")
            assert login_b.startswith(f"{role_b}:{role_b}:")
            assert login_a.rsplit(":", 1)[1] != login_b.rsplit(":", 1)[1]
            for session in (a, b):
                session("SET plan_cache_mode = force_generic_plan")
            a("PREPARE pinned AS SELECT array_agg(id ORDER BY id) FROM tenant_parent")
            b("PREPARE pinned AS SELECT array_agg(id ORDER BY id) FROM tenant_sibling")
            b("PREPARE owner_read AS SELECT array_agg(id ORDER BY id) FROM owner_parent")
            b("PREPARE invoker_read AS SELECT array_agg(id ORDER BY id) FROM invoker_parent")
            # The Trino time-travel queries separately verify these rows and pins.
            parent_rows, child_rows, sibling_rows = ["{10,20,20,30}"], ["{10,20,30}"], ["{90,90,99}"]
            allowed_a = dict(route=route_a, token=key_a, key=key_a, path=path_a)
            allowed_b = dict(route=route_b, token=key_b, key=key_b, path=path_b)
            rotated = dict(route=route_a, token=key_rotated, key=key_rotated, path=path_a)
            check("a-prepared-parent", a, "EXECUTE pinned", parent, parent_rows, **allowed_a)
            check("a-direct-child", a, "SELECT array_agg(id ORDER BY id) FROM tenant_child",
                  child, child_rows, **allowed_a)
            check("b-prepared-sibling", b, "EXECUTE pinned", sibling, sibling_rows, **allowed_b)
            check("b-owner-view", b, "EXECUTE owner_read", parent, parent_rows, **allowed_a)
            check("b-invoker-view-missing-mapping", b, "EXECUTE invoker_read", parent, [],
                  sqlstate="42704")

            # Warm B's bytes in A's own backend through an authorized owner view.
            check("a-authorized-sibling-cache-warm", a,
                  "SELECT array_agg(id ORDER BY id) FROM owner_sibling",
                  sibling, sibling_rows, **allowed_b)
            return_sibling = True
            try:
                check("a-warm-plan-sibling-catalog-result", a, "EXECUTE pinned", parent, [],
                      route=route_a, token=key_a, sqlstate="42501")
            finally:
                return_sibling = False

            # Wiring the valid B key to A's relation still cannot read A's
            # bytes. This is an actual provider 403, on A's approved root.
            sql(db, f"""
                ALTER USER MAPPING FOR {role_a} SERVER tenant_a OPTIONS
                    (SET s3_access_key '{key_b}', SET s3_secret_key '{key_b}-password');
            """)
            check("a-warm-plan-provider-denial", a, "EXECUTE pinned", parent, [],
                  route=route_a, token=key_a, key=key_b, path=path_a,
                  sqlstate="08000", denied_object=metadata_a)
            sql(db, f"""
                ALTER USER MAPPING FOR {role_b} SERVER tenant_b OPTIONS
                    (SET s3_access_key '{key_a}', SET s3_secret_key '{key_a}-password');
            """)
            check("b-warm-plan-provider-denial", b, "EXECUTE pinned", sibling, [],
                  route=route_b, token=key_b, key=key_a, path=path_b,
                  sqlstate="08000", denied_object=metadata_b)
            sql(db, f"""
                ALTER USER MAPPING FOR {role_b} SERVER tenant_b OPTIONS
                    (SET s3_access_key '{key_b}', SET s3_secret_key '{key_b}-password');
            """)
            sql(db, f"""
                ALTER USER MAPPING FOR {role_a} SERVER tenant_a OPTIONS
                    (SET token '{key_rotated}', SET s3_access_key '{key_rotated}',
                     SET s3_secret_key '{key_rotated}-password');
            """)
            check("a-warm-plan-rotated", a, "EXECUTE pinned", parent, parent_rows, **rotated)
            with login(db, role_a, login_env[role_a]) as reopened:
                reopened_login, = reopened(who)
                assert reopened_login.startswith(f"{role_a}:{role_a}:") and reopened_login != login_a
                check("a-reopened-rotated", reopened,
                      "SELECT array_agg(id ORDER BY id) FROM tenant_parent", parent, parent_rows,
                      **rotated)
            sql(db, f"DROP USER MAPPING FOR {role_a} SERVER tenant_a")
            check("a-warm-plan-revoked", a, "EXECUTE pinned", parent, [], sqlstate="42704")
            check("b-warm-owner-plan-revoked", b, "EXECUTE owner_read", parent, [],
                  sqlstate="42704")
            check("b-warm-sibling-still-allowed", b, "EXECUTE pinned", sibling, sibling_rows,
                  **allowed_b)
            assert a(who) == [login_a] and b(who) == [login_b]


def exercise_evolved(db, table, child, history):
    trino(f"ALTER TABLE {table} RENAME COLUMN id TO renamed_id")
    trino(f"INSERT INTO {table} VALUES (20,5),(40,6)")
    evolved = int(trino(history))
    assert evolved != child
    prefix, _, enrolled = catalog_identity(db)
    md = enrolled["metadata"]
    by_pin = {snapshot["snapshot-id"]: snapshot for snapshot in md["snapshots"]}
    assert by_pin[child]["schema-id"] != by_pin[evolved]["schema-id"]

    sql(db, f"""
        CREATE SERVER evolved FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke',
             s3_endpoint 'http://127.0.0.1:9000', s3_region 'us-east-1',
             catalog_prefix '{prefix}', expected_table_uuid '{md['table-uuid']}',
             storage_root '{md['location']}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER evolved OPTIONS
            (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        CREATE FOREIGN TABLE before_rename(seq integer, id bigint) SERVER evolved
            OPTIONS (table '{db}.events', snapshot_id '{child}');
        CREATE FOREIGN TABLE after_rename(renamed_id bigint, seq integer) SERVER evolved
            OPTIONS (table '{db}.events', snapshot_id '{evolved}');
    """)
    for relation, pin, field, expected, count in (
        ("before_rename", child, "id", "20|2\n30|4", "3"),
        ("after_rename", evolved, "renamed_id", "20|2\n30|4\n20|5\n40|6", "5"),
    ):
        projection = f"{field}, seq"
        predicate = f"WHERE {field} >= 20 ORDER BY seq"
        actual = trino(f"SELECT {projection} FROM {table} FOR VERSION AS OF {pin} {predicate}")
        assert actual.replace("\t", "|") == expected, (pin, actual)
        actual = sql(db, f"SELECT {projection} FROM {relation} {predicate}")
        assert actual == expected, (pin, actual)
        assert sql(db, f"SELECT count(*) FROM {relation}") == count, pin
    print(json.dumps({"case": "historical-schema-rename", "pins": [str(child), str(evolved)],
                      "counts": [3, 5]}), flush=True)


def exercise_added_column(db, table, before, history):
    """A table that evolved by ADDING an optional column (spec 05 §4, module
    06b).  The bound read of the newer snapshot reads the rows written
    before the column was added with NULL for it, and the older snapshot as
    it was; a predicate on the column sees the same rows Trino does."""
    trino(f"ALTER TABLE {table} ADD COLUMN note varchar")
    trino(f"INSERT INTO {table} VALUES (50,7,'fifty')")
    evolved = int(trino(history))
    assert evolved != before
    prefix, _, enrolled = catalog_identity(db)
    md = enrolled["metadata"]
    by_pin = {snapshot["snapshot-id"]: snapshot for snapshot in md["snapshots"]}
    assert by_pin[before]["schema-id"] != by_pin[evolved]["schema-id"]
    added = [field for field in md["schemas"] if field["schema-id"] == by_pin[evolved]["schema-id"]]
    assert len(added) == 1 and any(field["name"] == "note" and not field.get("required")
                                  for field in added[0]["fields"]), added
    sql(db, f"""
        CREATE FOREIGN TABLE before_add(seq integer, renamed_id bigint) SERVER evolved
            OPTIONS (table '{db}.events', snapshot_id '{before}');
        CREATE FOREIGN TABLE after_add(renamed_id bigint, seq integer, note varchar) SERVER evolved
            OPTIONS (table '{db}.events', snapshot_id '{evolved}');
    """)
    older = "20|2\n30|4\n20|5\n40|6"
    newer = "20|2|<NULL>\n30|4|<NULL>\n20|5|<NULL>\n40|6|<NULL>\n50|7|fifty"
    trino_older = trino(f"SELECT renamed_id, seq FROM {table} FOR VERSION AS OF {before} "
                        "WHERE renamed_id >= 20 ORDER BY seq")
    assert trino_older.replace("\t", "|") == older, (before, trino_older)
    trino_newer = trino(f"SELECT renamed_id, seq, coalesce(note, '<NULL>') FROM {table} "
                        f"FOR VERSION AS OF {evolved} WHERE renamed_id >= 20 ORDER BY seq")
    assert trino_newer.replace("\t", "|") == newer, (evolved, trino_newer)
    assert sql(db, "SELECT renamed_id, seq FROM before_add WHERE renamed_id >= 20 ORDER BY seq") == older
    assert sql(db, "SELECT renamed_id, seq, coalesce(note, '<NULL>') FROM after_add "
                   "WHERE renamed_id >= 20 ORDER BY seq") == newer
    # the rows the column's predicate keeps are Trino's, and only the newer
    # file is asked for the column: a predicate on it prunes nothing the
    # older files could answer
    counts = []
    for predicate in ("", "WHERE note IS NULL", "WHERE note = 'fifty'"):
        expected = trino(f"SELECT count(*) FROM {table} FOR VERSION AS OF {evolved} {predicate}")
        actual = sql(db, f"SELECT count(*) FROM after_add {predicate}")
        assert actual == expected, (predicate, actual, expected)
        counts.append(int(actual))
    assert counts == [6, 5, 1], counts
    print(json.dumps({"case": "historical-schema-add-column", "pins": [str(before), str(evolved)],
                      "counts": counts}), flush=True)


def exercise_dropped_column(db, table, before, history):
    """Compare Trino's position deletes and rows after dropping and reusing a column name."""
    trino(f"ALTER TABLE {table} ADD COLUMN tag varchar")
    trino(f"INSERT INTO {table} VALUES (60,8,'sixty','x'),(70,9,'seventy','y')")
    trino(f"DELETE FROM {table} WHERE tag = 'x'")
    trino(f"ALTER TABLE {table} DROP COLUMN tag")
    trino(f"INSERT INTO {table} VALUES (80,10,'eighty')")
    dropped = int(trino(history))
    assert dropped != before
    _, _, enrolled = catalog_identity(db)
    md = enrolled["metadata"]
    by_pin = {snapshot["snapshot-id"]: snapshot for snapshot in md["snapshots"]}
    schemas = [schema for schema in md["schemas"] if schema["schema-id"] == by_pin[dropped]["schema-id"]]
    assert len(schemas) == 1 and not any(field["name"] == "tag" for field in schemas[0]["fields"]), schemas
    old_tag_ids = {field["id"] for schema in md["schemas"] for field in schema["fields"]
                   if field["name"] == "tag"}
    assert len(old_tag_ids) == 1, old_tag_ids
    files = trino(f'SELECT content, record_count FROM iceberg.{db}."events$files" ORDER BY content, record_count')
    assert files, "the table has files"
    sql(db, f"""
        CREATE FOREIGN TABLE after_drop(renamed_id bigint, seq integer, note varchar) SERVER evolved
            OPTIONS (table '{db}.events', snapshot_id '{dropped}');
    """)
    rows = ("20|2|<NULL>\n30|4|<NULL>\n20|5|<NULL>\n40|6|<NULL>\n50|7|fifty\n70|9|seventy"
            "\n80|10|eighty")
    projection = "renamed_id, seq, coalesce(note, '<NULL>')"
    oracle = trino(f"SELECT {projection} FROM {table} FOR VERSION AS OF {dropped} "
                   "WHERE renamed_id >= 20 ORDER BY seq")
    assert oracle.replace("\t", "|") == rows, (dropped, oracle)
    actual = sql(db, f"SELECT {projection} FROM after_drop WHERE renamed_id >= 20 ORDER BY seq")
    assert actual == rows, actual
    count = trino(f"SELECT count(*) FROM {table} FOR VERSION AS OF {dropped}")
    assert sql(db, "SELECT count(*) FROM after_drop") == count == "8", count
    print(json.dumps({"case": "historical-schema-drop-column", "pins": [str(dropped)],
                      "counts": [int(count)], "files": files.splitlines()}), flush=True)

    # Add another column first so Trino gives the new tag a distinct ID.
    trino(f"ALTER TABLE {table} ADD COLUMN other varchar")
    trino(f"ALTER TABLE {table} ADD COLUMN tag varchar")
    # a schema change alone makes no snapshot here: the row makes the
    # snapshot the newer schema is read at
    trino(f"INSERT INTO {table} VALUES (90,11,'ninety','o','t')")
    reused = int(trino(history))
    assert reused != dropped
    _, _, enrolled = catalog_identity(db)
    snapshots = {snapshot["snapshot-id"]: snapshot for snapshot in enrolled["metadata"]["snapshots"]}
    assert snapshots[reused]["schema-id"] != snapshots[dropped]["schema-id"]
    newer = next(schema for schema in enrolled["metadata"]["schemas"]
                 if schema["schema-id"] == snapshots[reused]["schema-id"])
    tag_id = next(field["id"] for field in newer["fields"] if field["name"] == "tag")
    assert tag_id not in old_tag_ids, (tag_id, old_tag_ids)
    sql(db, f"""
        CREATE FOREIGN TABLE reused_name(renamed_id bigint, seq integer, note varchar, other varchar,
                                          tag varchar)
            SERVER evolved OPTIONS (table '{db}.events', snapshot_id '{reused}');
    """)
    projection = ("renamed_id, seq, coalesce(note, '<NULL>'), coalesce(other, '<NULL>'), "
                  "coalesce(tag, '<NULL>')")
    oracle = trino(f"SELECT {projection} FROM {table} FOR VERSION AS OF {reused} "
                   "WHERE renamed_id >= 50 ORDER BY seq")
    actual = sql(db, f"SELECT {projection} FROM reused_name WHERE renamed_id >= 50 ORDER BY seq")
    assert actual == oracle.replace("\t", "|"), (actual, oracle)
    assert sql(db, "SELECT count(*) FROM after_drop") == "8"
    print(json.dumps({"case": "historical-schema-drop-name-reused", "pin": str(reused),
                      "rows": len(actual.splitlines())}), flush=True)


def exercise_dropped_delete_key(db):
    """Register a real equality delete and a drop that restores schema 0.

    Trino writes position deletes in this profile. Build both snapshots here
    and use Trino to check the common projection on the parent. The delete
    applies by sequence to both files. Its non-NULL key matches rows only
    in the file with field 3.
    """
    fixture = import_module("embedded_reader_fixture")
    arrow_fs = import_module("pyarrow.fs")
    from urllib.parse import urlsplit

    namespace, name = f"{db}_dk", "droppedkey"
    table = f"iceberg.{namespace}.{name}"
    root = f"warehouse/droppedkey/{db}"
    location = f"s3://{root}"
    table_uuid = str(uuid.uuid4())
    parent, child = 9_007_199_254_740_993, 9_007_199_254_740_994
    data_snapshot = parent - 1
    local = pathlib.Path(tempfile.mkdtemp(prefix="scoped-droppedkey-"))
    data_dir, metadata_dir = local / "data", local / "metadata"
    data_dir.mkdir()
    metadata_dir.mkdir()

    def uri(path):
        return f"{location}/{path.relative_to(local).as_posix()}"

    without = [{"id": 1, "name": "a", "type": "long", "required": False},
               {"id": 2, "name": "b", "type": "long", "required": False}]
    with_grade = without + [{"id": 3, "name": "grade", "type": "long", "required": False}]

    def entry(path, content, fields, rows, sequence, equality_ids=None):
        fixture.write_parquet(path, fields, rows)
        return {"status": 1, "snapshot_id": parent if content else data_snapshot, "sequence_number": sequence,
                "file_sequence_number": sequence,
                "data_file": {"content": content, "file_path": uri(path), "file_format": "PARQUET",
                              "partition": {}, "record_count": len(rows),
                              "file_size_in_bytes": path.stat().st_size, "equality_ids": equality_ids}}

    before = entry(data_dir / "before.parquet", 0, with_grade, [(1, 10, 9), (2, 20, 7), (3, 30, 9)], 1)
    after = entry(data_dir / "after.parquet", 0, without, [(4, 40), (5, 50)], 1)
    delete = entry(data_dir / "equality.parquet", 2, [with_grade[2]], [(9,)], 2, [3])
    current_schema = {"type": "struct", "schema-id": 0, "fields": without}
    parent_schema = {"type": "struct", "schema-id": 1, "fields": with_grade}
    manifests = []
    for content, kind, entries in ((0, "data", [before, after]), (1, "deletes", [delete])):
        path = metadata_dir / f"{kind}.avro"
        fixture.write_avro(path, fixture.MANIFEST_SCHEMA,
                           {"schema": json.dumps(parent_schema), "schema-id": "1",
                            "partition-spec": "[]", "partition-spec-id": "0", "format-version": "2",
                            "content": kind}, entries)
        manifests.append({"manifest_path": uri(path), "manifest_length": path.stat().st_size,
                          "partition_spec_id": 0, "content": content, "sequence_number": content + 1,
                          "min_sequence_number": min(item["sequence_number"] for item in entries),
                          "added_snapshot_id": parent if content else data_snapshot, "added_files_count": len(entries),
                          "existing_files_count": 0, "deleted_files_count": 0,
                          "added_rows_count": sum(item["data_file"]["record_count"] for item in entries),
                          "existing_rows_count": 0, "deleted_rows_count": 0})
    def manifest_list(pin, previous, sequence):
        path = metadata_dir / f"snap-{pin}.avro"
        fixture.write_avro(path, fixture.MANIFEST_LIST_SCHEMA,
                           {"snapshot-id": str(pin), "parent-snapshot-id": str(previous),
                            "sequence-number": str(sequence), "format-version": "2"}, manifests)
        return uri(path)

    timestamp = 1735689600000  # 2025-01-01 UTC
    metadata_path = metadata_dir / "v1.metadata.json"
    metadata_path.write_text(json.dumps({
        "format-version": 2, "table-uuid": table_uuid, "location": location,
        "properties": {"write.format.default": "PARQUET"},
        "last-sequence-number": 3, "last-updated-ms": timestamp + 1, "last-column-id": 3,
        "schemas": [current_schema, parent_schema],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
        "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "current-snapshot-id": child,
        "refs": {"main": {"type": "branch", "snapshot-id": child}},
        "snapshots": [
            {"snapshot-id": parent, "parent-snapshot-id": data_snapshot, "schema-id": 1,
             "sequence-number": 2, "timestamp-ms": timestamp,
             "manifest-list": manifest_list(parent, data_snapshot, 2), "summary": {"operation": "delete"}},
            {"snapshot-id": child, "parent-snapshot-id": parent, "schema-id": 0, "sequence-number": 3,
             "timestamp-ms": timestamp + 1, "manifest-list": manifest_list(child, parent, 3),
             "summary": {"operation": "replace"}},
        ],
        "snapshot-log": [{"snapshot-id": parent, "timestamp-ms": timestamp},
                         {"snapshot-id": child, "timestamp-ms": timestamp + 1}],
    }, indent=2) + "\n")

    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")

    def rest(path, method="GET", body=None):
        request = urllib.request.Request(catalog + path, method=method,
                                         headers={"Content-Type": "application/json"},
                                         data=json.dumps(body).encode() if body is not None else None)
        with urllib.request.urlopen(request, timeout=15) as reply:
            return reply.read()

    endpoint = urlsplit(os.getenv("LH_S3", "http://127.0.0.1:9000"))
    s3 = arrow_fs.S3FileSystem(endpoint_override=endpoint.netloc, scheme=endpoint.scheme,
                              region="us-east-1", access_key="lakehouse-test",
                              secret_key="lakehouse-test-password")
    uploaded = []

    def upload():
        for directory in (data_dir, metadata_dir):
            for file in sorted(directory.iterdir()):
                key = f"{root}/{file.relative_to(local).as_posix()}"
                if key not in uploaded:
                    with s3.open_output_stream(key) as dest:
                        dest.write(file.read_bytes())
                    uploaded.append(key)

    config = json.loads(rest("/v1/config?warehouse=smoke"))
    prefix = (config.get("defaults", {}) | config.get("overrides", {}))["prefix"]
    namespaces = f"/v1/{prefix}/namespaces"
    route = f"{namespaces}/{namespace}/tables/{name}"
    registered = False
    try:
        upload()
        rest(namespaces, "POST", {"namespace": [namespace]})
        try:
            rest(f"{namespaces}/{namespace}/register", "POST",
                 {"name": name, "metadata-location": uri(metadata_path)})
            registered = True
            # The parent has the key column and references the exact same
            # data and delete files as the child. Use its visible rows as
            # the independent oracle for the projection shared by both.
            oracle = trino(f"SELECT a, b FROM {table} FOR VERSION AS OF {parent} ORDER BY a")
            assert oracle.replace("\t", "|") == "2|20\n4|40\n5|50", oracle
            sql(db, f"""
                CREATE SERVER keyed FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{catalog}', warehouse 'smoke',
                     s3_endpoint '{endpoint.geturl()}', s3_region 'us-east-1',
                     catalog_prefix '{prefix}', expected_table_uuid '{table_uuid}',
                     storage_root '{location}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER keyed OPTIONS
                    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                CREATE FOREIGN TABLE keyed_rows(a bigint, b bigint) SERVER keyed
                    OPTIONS (table '{namespace}.{name}', snapshot_id '{child}');
                CREATE FOREIGN TABLE keyed_hidden(grade bigint) SERVER keyed
                    OPTIONS (table '{namespace}.{name}', snapshot_id '{child}');
                CREATE FOREIGN TABLE keyed_parent(a bigint, b bigint, grade bigint) SERVER keyed
                    OPTIONS (table '{namespace}.{name}', snapshot_id '{parent}');
            """)
            actual = sql(db, "SELECT a, b FROM keyed_rows ORDER BY a")
            assert actual == oracle.replace("\t", "|"), (actual, oracle)
            assert sql(db, "SELECT count(*) FROM keyed_rows") == "3"
            sql(db, "SELECT grade FROM keyed_hidden", error="58030")
            # the parent snapshot, the column's own, reads Trino's rows as well
            parent_rows = sql(db, "SELECT a, b, coalesce(grade::text, '<NULL>') FROM keyed_parent "
                                  "ORDER BY a")
            assert parent_rows == "2|20|7\n4|40|<NULL>\n5|50|<NULL>", parent_rows
            print(json.dumps({"case": "dropped-delete-key", "pin": str(child), "parent": str(parent),
                              "rows": actual.splitlines(), "oracle": oracle.splitlines()}), flush=True)
        finally:
            if registered:
                rest(route + "?purgeRequested=false", "DELETE")
            rest(f"{namespaces}/{namespace}", "DELETE")
    finally:
        for key in uploaded:
            s3.delete_file(key)
        shutil.rmtree(local, ignore_errors=True)


def main():
    if not __debug__:
        raise RuntimeError("the smoke requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tls-root-cert", help="use verify-full TCP and SCRAM for the tenant logins")
    args = parser.parse_args()
    db = "bound_" + uuid.uuid4().hex
    table = f"iceberg.{db}.events"
    other = f"iceberg.{db}.events_old"
    sql("postgres", f"CREATE DATABASE {db}")
    try:
        sql(db, "CREATE EXTENSION lakehouse")
        trino(f"CREATE SCHEMA iceberg.{db}")
        try:
            trino(f"CREATE TABLE {table} (id bigint, seq integer) WITH "
                  f"(format_version=2, location='s3://warehouse/scope-a/{db}')")
            trino(f"INSERT INTO {table} VALUES (10,1),(20,2),(20,3),(30,4)")
            history = (
                f'SELECT snapshot_id FROM iceberg.{db}."events$history" '
                'ORDER BY made_current_at DESC LIMIT 1'
            )
            parent = int(trino(history))
            trino(f"DELETE FROM {table} WHERE seq=3")
            child = int(trino(history))
            assert child != parent
            enrolled = catalog_identity(db)
            exercise(db, parent, child, *enrolled)

            trino(f"CREATE TABLE {other} (id bigint) WITH "
                  f"(format_version=2, location='s3://warehouse/scope-a-old/{db}')")
            trino(f"INSERT INTO {other} VALUES (90),(90),(99)")
            sibling = int(trino(
                f'SELECT snapshot_id FROM iceberg.{db}."events_old$history" '
                'ORDER BY made_current_at DESC LIMIT 1'
            ))
            for source, pin, expected in (
                (table, parent, "10\n20\n20\n30"), (table, child, "10\n20\n30"),
                (other, sibling, "90\n90\n99"),
            ):
                actual = trino(f"SELECT id FROM {source} FOR VERSION AS OF {pin} ORDER BY id")
                assert actual == expected, (source, pin, actual)
            exercise_tenants(db, parent, child, sibling, enrolled, catalog_identity(db, "events_old"),
                             args.tls_root_cert)
            exercise_evolved(db, table, child, history)
            exercise_added_column(db, table, int(trino(history)), history)
            exercise_dropped_column(db, table, int(trino(history)), history)
            exercise_dropped_delete_key(db)
            if args.tls_root_cert:
                print(json.dumps({"check": "scoped_tls_scram", "refusals": ["hostname", "password", "cleartext"]}), flush=True)
        finally:
            trino(f"DROP TABLE IF EXISTS {other}")
            trino(f"DROP TABLE IF EXISTS {table}")
            trino(f"DROP SCHEMA iceberg.{db}")
    finally:
        sql("postgres", f"DROP DATABASE {db}")
        sql("postgres", "DROP ROLE IF EXISTS " + ", ".join(tenant_roles(db)))


if __name__ == "__main__":
    main()
