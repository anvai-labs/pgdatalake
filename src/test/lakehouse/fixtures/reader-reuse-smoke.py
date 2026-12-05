"""Before/after smoke for lake reader request reuse (specs/lakehouse/23-reader-reuse.md).

An in-process origin serves the REST catalog and the object store and records
every request it receives. Each workload statement runs in ONE backend with
both ledgers reset before it, so the wire record, the product counters and the
rows of one statement can be reconciled. The same statement runs on both
faces: a foreign table and an attached managed table.

    python3 reader-reuse-smoke.py                      # CI: exact assertions, reuse off
    python3 reader-reuse-smoke.py --arm on             # CI: exact assertions, reuse on
    python3 reader-reuse-smoke.py --arm on --receipt out.json --samples 7 --latency-ms 10

`--arm on` sets the reuse settings under test and asserts the request shape they
are specified to produce; `--arm off` asserts the shape before reuse.
"""

import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from uuid import uuid4

from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro, write_parquet
from publication_fixture import PSQL

FIELDS = [{"id": 1, "name": "id", "type": "long", "required": True},
          {"id": 2, "name": "v", "type": "long", "required": False}]
KINDS = ("catalog_config", "catalog_load_table", "metadata_whole", "manifest_list", "manifest",
         "data_head", "footer_range", "data_range", "data_whole")
# Read-path policy is pinned so the request shape does not move with a default.
SETTINGS = {
    "lakehouse.cache_enabled": "on",
    "lakehouse.read_coalescing": "off",
    "lakehouse.read_window_growth": "off",
    "lakehouse.parallel_small_ranges": "off",
}
# The reuse settings under test (spec 23), by arm.
ARMS = {
    "off": {},
    "on": {"lakehouse.reuse_scope": "statement"},
}
RESET = "SELECT lakehouse.request_stats_reset(); SELECT lakehouse.origin_stats_reset();"
LEDGERS = ("SELECT lakehouse.request_stats()::text; "
           "SELECT head_gets, whole_gets, range_gets, whole_bytes, range_bytes "
           "FROM lakehouse.origin_stats();")
# table: (data files at the first version, manifests)
TABLE_SHAPE = {"small": (1, 1), "wide": (12, 2)}
# table: (sum of id at each version)
TABLE_SUMS = {"small": (20100, 45150), "wide": (720600,)}
# name: (fixture table, statement, expected value, scans, walks with reuse on).
# A walk is one observation of the table: with reuse off every scan walks,
# with reuse on the scans of one statement share a walk. Every scan here
# opens the table's files (a bare count(*) would be answered from the
# manifests).
WORKLOADS = {
    "w1_short_read": ("small", "SELECT sum(id) FROM {t}", 20100, 1, 1),
    "w2_three_scans": ("small", "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id "
                                 "JOIN {t} c ON b.id = c.id", 200, 3, 1),
    "w3_wide_scan": ("wide", "SELECT sum(id) FROM {t}", 720600, 1, 1),
    "w8_nested_statement": ("small", "SELECT {fn}() + (SELECT sum(id) FROM {t}) "
                                      "+ (SELECT sum(id) FROM {t})", 60300, 3, 2),
}


def ids(first, last):
    return [(value, value * 10) for value in range(first, last + 1)]


def iceberg_table(directory, location, table_uuid, groups, files_per_manifest, commit=()):
    """One snapshot, then optionally the snapshot a second commit adds. Each
    manifest names up to `files_per_manifest` data files, one file per group
    of rows. Returns the origin's objects and the metadata location of each
    version, oldest first, as the catalog hands them out."""
    directory.mkdir()
    schema = {"type": "struct", "schema-id": 0, "fields": FIELDS}
    files, next_file = [], 1

    def write_snapshot(snapshot, rows):
        nonlocal next_file
        written = []
        for group in rows:
            data = directory / f"data-{next_file}.parquet"
            write_parquet(data, FIELDS, group)
            written.append((data, len(group)))
            next_file += 1
        manifests = []
        for number, first in enumerate(range(0, len(written), files_per_manifest), start=1):
            named = written[first:first + files_per_manifest]
            manifest = directory / f"s{snapshot}-manifest-{number}.avro"
            write_avro(manifest, MANIFEST_SCHEMA, {
                "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
                "partition-spec-id": "0", "format-version": "2", "content": "data",
            }, [{
                "status": 1, "snapshot_id": snapshot,
                "data_file": {"content": 0, "file_path": f"{location}/{data.name}",
                              "file_format": "PARQUET", "record_count": rows,
                              "partition": {}, "file_size_in_bytes": data.stat().st_size},
            } for data, rows in named])
            manifests.append({
                "manifest_path": f"{location}/{manifest.name}",
                "manifest_length": manifest.stat().st_size,
                "partition_spec_id": 0, "content": 0, "sequence_number": snapshot,
                "min_sequence_number": snapshot, "added_snapshot_id": snapshot,
                "added_files_count": len(named), "existing_files_count": 0,
                "deleted_files_count": 0, "added_rows_count": sum(n for _, n in named),
                "existing_rows_count": 0, "deleted_rows_count": 0,
            })
        # A commit carries the snapshots before it forward: its list names
        # their live manifests too.
        carried[:0] = manifests
        listing = directory / f"snap-{snapshot}.avro"
        write_avro(listing, MANIFEST_LIST_SCHEMA, {
            "snapshot-id": str(snapshot), "parent-snapshot-id":
            "null" if snapshot == 1 else str(snapshot - 1),
            "sequence-number": str(snapshot), "format-version": "2",
        }, carried)
        return {
            "snapshot-id": snapshot, "sequence-number": snapshot, "schema-id": 0,
            "timestamp-ms": snapshot, "manifest-list": f"{location}/{listing.name}",
            "summary": {"operation": "append"},
        }

    snapshots, pointers, carried = [], [], []
    for version, rows in enumerate((groups, *commit), start=1):
        snapshots.append(write_snapshot(version, rows))
        metadata = directory / f"{version:05d}-{version}.metadata.json"
        metadata.write_text(json.dumps({
            "format-version": 2, "table-uuid": str(table_uuid), "location": location,
            "last-sequence-number": version, "last-updated-ms": version, "last-column-id": 2,
            "schemas": [schema], "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
            "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0, "current-snapshot-id": version,
            "refs": {"main": {"type": "branch", "snapshot-id": version}},
            "snapshots": snapshots,
            "snapshot-log": [{"snapshot-id": s["snapshot-id"], "timestamp-ms": s["timestamp-ms"]}
                             for s in snapshots],
        }))
        pointers.append(f"{location}/{metadata.name}")
    prefix = location.removeprefix("s3://")
    return ({f"/{prefix}/{path.name}": path.read_bytes()
             for path in directory.iterdir()}, pointers)


class Origin:
    """The REST catalog and the object store in one process, on loopback."""

    def __init__(self, objects, namespace, versions, latency):
        self.objects, self.latency = objects, latency
        # what loadTable answers for each table, by version
        self.versions = {f"/v1/namespaces/{namespace}/tables/{name}": pointers
                         for name, pointers in versions.items()}
        self.routes = {}
        self.requests = []  # (method, path, Range header or None, status, body bytes)

    def point(self, table, version):
        """Make the catalog name one version of `table`: another engine's commit."""
        route = next(route for route in self.versions if route.endswith(f"/tables/{table}"))
        self.routes[route] = self.versions[route][version]

    @contextmanager
    def serve(self):
        origin = self

        class Handler(BaseHTTPRequestHandler):
            def respond(self):
                byte_range = self.headers.get("Range")
                if origin.latency:
                    time.sleep(origin.latency)
                data, status, headers = b"", 404, []
                if self.command not in ("GET", "HEAD"):
                    status = 405
                elif self.path in origin.routes:
                    data = json.dumps({"metadata-location": origin.routes[self.path]}).encode()
                    status = 200
                elif self.path in origin.objects:
                    data = origin.objects[self.path]
                    status = 200
                    if byte_range:
                        match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                        start = int(match[1]) if match else len(data)
                        if start >= len(data):
                            status = 416
                        else:
                            end = min(int(match[2]) + 1, len(data)) if match[2] else len(data)
                            headers.append(("Content-Range", f"bytes {start}-{end - 1}/{len(data)}"))
                            data, status = data[start:end], 206
                if status in (200, 206) and self.path in origin.objects:
                    headers.append(("ETag", '"' + os.path.basename(self.path) + '"'))
                sent = len(data) if self.command == "GET" else 0
                origin.requests.append((self.command, self.path, byte_range, status, sent))
                if status == 404:
                    self.send_error(404)
                    return
                self.send_response(status)
                for name, value in headers + [("Content-Length", str(len(data)))]:
                    self.send_header(name, value)
                self.end_headers()
                if self.command == "GET":
                    self.wfile.write(data)

            do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}"
        finally:
            server.shutdown()
            worker.join()


def classify(requests, objects):
    """Count and size the requests a statement issued, by what they asked for."""
    counts, sizes = Counter(), Counter()
    for method, path, byte_range, status, size in requests:
        assert status in (200, 206), (method, path, status)
        data = objects.get(path)
        kind = None
        if path.startswith("/v1/config"):
            kind = "catalog_config"
        elif path.startswith("/v1/"):
            kind = "catalog_load_table"
        elif path.endswith(".metadata.json"):
            kind = "metadata_whole"
        elif "/snap-" in path:
            kind = "manifest_list"
        elif "-manifest-" in path:
            kind = "manifest"
        elif path.endswith(".parquet"):
            footer = len(data) - 8 - int.from_bytes(data[-8:-4], "little")
            if method == "HEAD":
                kind = "data_head"
            elif byte_range and int(byte_range.removeprefix("bytes=").split("-")[0]) >= footer:
                kind = "footer_range"
            elif byte_range:
                kind = "data_range"
            else:
                kind = "data_whole"
        assert kind is not None, ("a request the classifier does not know", method, path)
        counts[kind] += 1
        sizes[kind] += size
    return ({kind: counts[kind] for kind in KINDS}, {kind: sizes[kind] for kind in KINDS})


class Backend:
    """One psql process, so one PostgreSQL backend, for every statement."""

    END = "@@reader-reuse-end@@"

    def __init__(self, db):
        self.psql = subprocess.Popen(
            PSQL[:2] + ["-d", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, bufsize=1,
            env=dict(os.environ, PGAPPNAME="reader_reuse_smoke", PGCONNECT_TIMEOUT="5"))

    def run(self, statement):
        """Send one statement; return its output once it has completed. The
        statement is terminated with a semicolon: psql keeps an unterminated
        query pending across a backslash command."""
        self.psql.stdin.write(f"{statement.rstrip().rstrip(';')};\n\\echo {self.END}\n")
        self.psql.stdin.flush()
        lines = []
        for line in self.psql.stdout:
            if line.strip() == self.END:
                return "\n".join(lines)
            lines.append(line.rstrip("\n"))
        raise RuntimeError("psql exited: " + "\n".join(lines))

    def must(self, statement):
        out = self.run(statement)
        assert "ERROR" not in out, (statement, out)
        return out

    def close(self):
        self.psql.stdin.close()
        self.psql.wait(timeout=10)


def measure(backend, origin, objects, statement):
    """Run one statement in the backend and reconcile wire and ledgers."""
    mark = len(origin.requests)
    backend.must(RESET)
    started = time.perf_counter()
    output = backend.run(statement)
    wall = time.perf_counter() - started
    ledger, origin_counts = backend.must(LEDGERS).splitlines()
    head, whole, ranges, whole_bytes, range_bytes = map(int, origin_counts.split("|"))
    requests, sizes = classify(origin.requests[mark:], objects)
    return {
        "statement": statement,
        "output": output,
        "wall_s": wall,
        "requests": requests,
        "bytes": sizes,
        "product": {
            "request_stats": json.loads(ledger),
            "head_gets": head, "whole_gets": whole, "range_gets": ranges,
            "whole_bytes": whole_bytes, "range_bytes": range_bytes,
        },
    }


def check(sample, scans, walks, manifests, files):
    """The request shape of one statement: `scans` of one table with
    `manifests` manifests that opens `files` data files per scan, making
    `walks` independent observations of the table."""
    requests = sample["requests"]
    expected = {
        "catalog_config": walks, "catalog_load_table": walks, "metadata_whole": walks,
        "manifest_list": walks, "manifest": walks * manifests, "data_head": scans * files,
        "footer_range": 2 * walks * files, "data_range": walks * files, "data_whole": 0,
    }
    for kind, count in expected.items():
        assert requests[kind] == count, (kind, requests, expected)
    stats = sample["product"]["request_stats"]
    assert stats["catalog_config_gets"] == requests["catalog_config"], (stats, requests)
    assert stats["catalog_load_table_gets"] == requests["catalog_load_table"], (stats, requests)
    assert stats["catalog_list_gets"] == 0, stats
    product = sample["product"]
    assert product["whole_gets"] == sum(requests[k] for k in
                                        ("metadata_whole", "manifest_list", "manifest")), product
    assert product["head_gets"] == requests["data_head"], product
    assert product["range_gets"] == requests["footer_range"] + requests["data_range"], product


def report(name, relation, runs):
    walls = sorted(sample["wall_s"] for sample in runs)
    print(json.dumps({
        "case": "reader-reuse", "workload": name, "relation": relation,
        "requests": runs[0]["requests"], "wall_s": walls[len(walls) // 2],
        "wall_s_min": walls[0], "wall_s_max": walls[-1], "samples": len(runs),
    }), flush=True)
    return {
        "statement": runs[0]["statement"],
        "output": runs[0]["output"],
        "requests": runs[0]["requests"],
        "bytes": runs[0]["bytes"],
        "product": runs[0]["product"],
        "wall_s": [sample["wall_s"] for sample in runs],
    }


def run_workload(backend, origin, objects, name, relation, function, arm, samples):
    """Run one workload `samples` times; every run must return the expected
    value and have the request shape its arm is specified to produce."""
    table, template, value, scans, shared_walks = WORKLOADS[name]
    statement = template.format(t=relation, fn=function)
    runs = [measure(backend, origin, objects, statement) for _ in range(samples)]
    walks = scans if arm == "off" else shared_walks
    for sample in runs:
        assert sample["output"] == str(value), (name, sample["output"], value)
        check(sample, scans=scans, walks=walks, manifests=TABLE_SHAPE[table][1],
              files=TABLE_SHAPE[table][0])
    return report(name, relation, runs)


def probe_next_statement(backend, origin, objects, relation, arm, samples):
    """A scope ends with its statement. Another engine commits between two
    statements; the second one must observe the commit, under either arm."""
    origin.point("small", 0)
    before = measure(backend, origin, objects, f"SELECT sum(id) FROM {relation}")
    origin.point("small", 1)
    runs = [measure(backend, origin, objects, f"SELECT sum(id) FROM {relation}")
            for _ in range(samples)]
    origin.point("small", 0)
    assert before["output"] == "20100", before["output"]
    check(before, scans=1, walks=1, manifests=1, files=1)
    for sample in runs:
        assert sample["output"] == "45150", "a statement observed an earlier statement's table"
        # the commit carried the first manifest forward and added one file
        check(sample, scans=1, walks=1, manifests=2, files=2)
    return {"before_commit": before["output"], "after_commit": report(
        "w6_statement_after_a_blind_commit", relation, runs)}


def probe_cursor(backend, origin, objects, relation):
    """A cursor holds the session it opened with; a statement after it does
    not hold the cursor's scope. Each statement here is its own psql
    round trip, so the cursor needs an explicit transaction."""
    origin.point("small", 0)
    tag = relation.rsplit("_fdw_", 1)[0]
    declared = measure(backend, origin, objects,
                       f"BEGIN; DECLARE {tag}_cur CURSOR FOR SELECT sum(id) FROM {relation}")
    origin.point("small", 1)
    fetched = measure(backend, origin, objects,
                      f"FETCH 1 IN {tag}_cur; CLOSE {tag}_cur; COMMIT;")
    after = measure(backend, origin, objects, f"SELECT sum(id) FROM {relation}")
    origin.point("small", 0)
    assert fetched["output"] == "20100", ("the cursor left its DECLARE snapshot",
                                          fetched["output"])
    assert after["output"] == "45150", ("a statement reused the closed cursor's scope",
                                        after["output"])
    check(declared, scans=1, walks=1, manifests=1, files=0)
    return {"declared": declared["requests"], "fetched": fetched["requests"],
            "after": after["output"]}


def environment(backend):
    """Where the behavior was observed (RULES §10): the source, the loaded
    module, the server and the pinned read-path settings."""
    repo = Path(__file__).resolve().parents[4]
    git = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                         capture_output=True, text=True)
    dirty = subprocess.run(["git", "-C", str(repo), "status", "--porcelain"],
                           capture_output=True, text=True).stdout.strip() != ""
    module = None
    psql = shutil.which(PSQL[0]) or PSQL[0]
    pg_config = shutil.which("pg_config") or str(Path(psql).resolve().parent / "pg_config")
    if os.path.exists(pg_config):
        for suffix in (".so", ".dylib"):
            candidate = Path(subprocess.run([pg_config, "--pkglibdir"], capture_output=True,
                                            text=True).stdout.strip()) / ("lakehouse" + suffix)
            if candidate.is_file():
                module = hashlib.sha256(candidate.read_bytes()).hexdigest()
                break
    return {
        "source_sha": git.stdout.strip() or None,
        "source_dirty": dirty,
        "module_sha256": module,
        "server_version": backend.must("SELECT version()"),
        "debug_assertions": backend.must("SHOW debug_assertions"),
        "settings": SETTINGS,
        "origin": "in-process loopback REST catalog and object store",
        "evidence": "Emulator or fixture for request behavior; Local runtime for SQL results",
    }


def main():
    if not __debug__:
        raise RuntimeError("the reader-reuse smoke requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm", choices=sorted(ARMS), default="off")
    parser.add_argument("--receipt", help="write every workload's samples to this JSON file")
    parser.add_argument("--samples", type=int, default=1)
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()
    settings = {**SETTINGS, **ARMS[args.arm]}

    tag = "rr_" + uuid4().hex[:8]
    with tempfile.TemporaryDirectory() as scratch:
        small, wide = Path(scratch) / "small", Path(scratch) / "wide"
        tables = {
            "small": iceberg_table(small, f"s3://warehouse/{tag}/small", uuid4(), [ids(1, 200)],
                                   files_per_manifest=1, commit=[[ids(201, 300)]]),
            "wide": iceberg_table(wide, f"s3://warehouse/{tag}/wide", uuid4(),
                                  [ids(step * 100 + 1, step * 100 + 100) for step in range(12)],
                                  files_per_manifest=6),
        }
        for name, (sums) in TABLE_SUMS.items():
            assert len(tables[name][1]) == len(sums), name
        objects = {path: body for bodies, _ in tables.values() for path, body in bodies.items()}
        origin = Origin({"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {}}', **objects},
                        namespace=tag,
                        versions={name: pointers for name, (_, pointers) in tables.items()},
                        latency=args.latency_ms / 1000)
        for name in tables:
            origin.point(name, 0)
        with origin.serve() as endpoint:
            backend = Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                backend.must("\n".join([
                    "CREATE EXTENSION IF NOT EXISTS lakehouse;",
                    "CREATE EXTENSION IF NOT EXISTS plpgsql;",
                    f"CREATE FOREIGN DATA WRAPPER {tag}_wrapper "
                    "HANDLER lakehouse.lakehouse_fdw_handler;",
                    f"CREATE SERVER {tag}_server FOREIGN DATA WRAPPER {tag}_wrapper OPTIONS "
                    f"(endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');",
                    f"CREATE USER MAPPING FOR CURRENT_USER SERVER {tag}_server OPTIONS "
                    "(s3_access_key 'fixture', s3_secret_key 'fixture-secret');",
                    *(f"SET {name} = '{value}';" for name, value in settings.items()),
                    *(f"CREATE FOREIGN TABLE {tag}_fdw_{name} (id bigint, v bigint) "
                      f"SERVER {tag}_server OPTIONS (table '{tag}.{name}');" for name in tables),
                    *(f"CREATE TABLE {tag}_managed_{name} (id bigint, v bigint) "
                      f"USING lakehouse WITH (write_mode='cow');" for name in tables),
                    *(f"SELECT lakehouse.attach_table('{tag}_managed_{name}', "
                      f"'{tag}.{name}', '{tag}_server');" for name in tables),
                    *(f"CREATE FUNCTION {tag}_{face}_fn() RETURNS bigint LANGUAGE plpgsql AS $$ "
                      f"BEGIN RETURN (SELECT sum(id) FROM {tag}_{face}_small); END $$;"
                      for face in ("fdw", "managed")),
                ]))
                receipt = {
                    "environment": environment(backend),
                    "arm": args.arm,
                    "settings": settings,
                    "latency_ms": args.latency_ms,
                    "samples": args.samples,
                    "workloads": {},
                }
                workloads = receipt["workloads"]
                for name in WORKLOADS:
                    for face in ("fdw", "managed"):
                        table = WORKLOADS[name][0]
                        workloads[f"{name}/{face}"] = run_workload(
                            backend, origin, objects, name, f"{tag}_{face}_{table}",
                            f"{tag}_{face}_fn", args.arm, args.samples)
                for face in ("fdw", "managed"):
                    workloads[f"w6_after_blind_commit/{face}"] = probe_next_statement(
                        backend, origin, objects, f"{tag}_{face}_small", args.arm, args.samples)
                workloads["w5_cursor"] = probe_cursor(backend, origin, objects,
                                                       f"{tag}_fdw_small")
            finally:
                # A failed run must not hide behind its own cleanup.
                try:
                    backend.run(f"DROP FOREIGN TABLE IF EXISTS {tag}_fdw_small, {tag}_fdw_wide CASCADE;"
                                f"DROP TABLE IF EXISTS {tag}_managed_small, {tag}_managed_wide CASCADE;"
                                f"DROP FUNCTION IF EXISTS {tag}_fdw_fn, {tag}_managed_fn;"
                                f"DROP SERVER {tag}_server CASCADE; "
                                f"DROP FOREIGN DATA WRAPPER {tag}_wrapper;")
                except (OSError, ValueError, RuntimeError):
                    pass
                try:
                    backend.close()
                except (OSError, ValueError, RuntimeError):
                    pass
    if args.receipt:
        Path(args.receipt).write_text(json.dumps(receipt, indent=1) + "\n")
        print(json.dumps({"case": "reader-reuse", "receipt": args.receipt}), flush=True)


if __name__ == "__main__":
    main()
