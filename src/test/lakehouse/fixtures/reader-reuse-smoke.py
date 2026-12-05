"""Before/after smoke for lake reader request reuse (specs/lakehouse/23-reader-reuse.md).

An in-process origin serves the REST catalog and the object store and records
every request it receives. Each workload statement runs in ONE backend with
both ledgers reset before it, so the wire record, the product counters and the
rows of one statement can be reconciled. The same statement runs on both
faces: a foreign table and an attached managed table.

    python3 reader-reuse-smoke.py                                   # CI: exact assertions
    python3 reader-reuse-smoke.py --receipt out.json --samples 7 --latency-ms 10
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
RESET = "SELECT lakehouse.request_stats_reset(); SELECT lakehouse.origin_stats_reset();"
LEDGERS = ("SELECT lakehouse.request_stats()::text; "
           "SELECT head_gets, whole_gets, range_gets, whole_bytes, range_bytes "
           "FROM lakehouse.origin_stats();")
# table: (data files, manifests)
TABLE_SHAPE = {"small": (1, 1), "wide": (12, 2)}
# name: (fixture table, statement, expected value)
WORKLOADS = {
    "w1_short_read": ("small", "SELECT sum(id) FROM {t}", 20100),
    "w2_three_scans": ("small", "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id "
                                 "JOIN {t} c ON b.id = c.id", 200),
    "w3_wide_scan": ("wide", "SELECT sum(id) FROM {t}", 720600),
}


def ids(first, last):
    return [(value, value * 10) for value in range(first, last + 1)]


def iceberg_table(directory, location, table_uuid, groups, files_per_manifest):
    """One snapshot; each manifest names up to `files_per_manifest` data files,
    one file per group of rows. Returns the origin's objects and the pointer."""
    directory.mkdir()
    schema = {"type": "struct", "schema-id": 0, "fields": FIELDS}
    files = []
    for number, rows in enumerate(groups, start=1):
        data = directory / f"data-{number}.parquet"
        write_parquet(data, FIELDS, rows)
        files.append((data, len(rows)))
    manifests = []
    for number, first in enumerate(range(0, len(files), files_per_manifest), start=1):
        named = files[first:first + files_per_manifest]
        manifest = directory / f"manifest-{number}.avro"
        write_avro(manifest, MANIFEST_SCHEMA, {
            "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
            "partition-spec-id": "0", "format-version": "2", "content": "data",
        }, [{
            "status": 1, "snapshot_id": 1,
            "data_file": {"content": 0, "file_path": f"{location}/{data.name}",
                          "file_format": "PARQUET", "record_count": rows, "partition": {},
                          "file_size_in_bytes": data.stat().st_size},
        } for data, rows in named])
        manifests.append({
            "manifest_path": f"{location}/{manifest.name}",
            "manifest_length": manifest.stat().st_size,
            "partition_spec_id": 0, "content": 0, "sequence_number": number,
            "min_sequence_number": number, "added_snapshot_id": 1,
            "added_files_count": len(named), "existing_files_count": 0,
            "deleted_files_count": 0, "added_rows_count": sum(rows for _, rows in named),
            "existing_rows_count": 0, "deleted_rows_count": 0,
        })
    listing = directory / "snap-1.avro"
    write_avro(listing, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "1",
        "format-version": "2",
    }, manifests)
    metadata = directory / "00001-1.metadata.json"
    metadata.write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location,
        "last-sequence-number": len(manifests), "last-updated-ms": 1, "last-column-id": 2,
        "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
        "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "current-snapshot-id": 1,
        "refs": {"main": {"type": "branch", "snapshot-id": 1}},
        "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "schema-id": 0, "timestamp-ms": 1,
                       "manifest-list": f"{location}/{listing.name}",
                       "summary": {"operation": "append"}}],
        "snapshot-log": [{"snapshot-id": 1, "timestamp-ms": 1}],
    }))
    prefix = location.removeprefix("s3://")
    return ({f"/{prefix}/{path.name}": path.read_bytes()
             for path in directory.iterdir()},
            f"{location}/{metadata.name}")


class Origin:
    """The REST catalog and the object store in one process, on loopback."""

    def __init__(self, objects, routes, latency):
        self.objects, self.routes, self.latency = objects, routes, latency
        self.requests = []  # (method, path, Range header or None, status, body bytes)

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
        elif "/manifest-" in path:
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


def check(sample, scans, manifests, files):
    """The request shape of one statement: `scans` walks of one table with
    `manifests` manifests that opens `files` data files per walk."""
    requests = sample["requests"]
    expected = {
        "catalog_config": scans, "catalog_load_table": scans, "metadata_whole": scans,
        "manifest_list": scans, "manifest": scans * manifests, "data_head": scans * files,
        "footer_range": 2 * scans * files, "data_whole": 0,
    }
    for kind, count in expected.items():
        assert requests[kind] == count, (kind, requests, expected)
    assert requests["data_range"] >= scans, requests
    stats = sample["product"]["request_stats"]
    assert stats["catalog_config_gets"] == requests["catalog_config"], (stats, requests)
    assert stats["catalog_load_table_gets"] == requests["catalog_load_table"], (stats, requests)
    assert stats["catalog_list_gets"] == 0, stats
    product = sample["product"]
    assert product["whole_gets"] == sum(requests[k] for k in
                                        ("metadata_whole", "manifest_list", "manifest")), product
    assert product["head_gets"] == requests["data_head"], product
    assert product["range_gets"] == requests["footer_range"] + requests["data_range"], product


def run_workload(backend, origin, objects, name, relation, samples):
    """Run one workload `samples` times in the backend; every run must return
    the expected value and the expected request shape."""
    table, template, value = WORKLOADS[name]
    scans = 3 if name == "w2_three_scans" else 1
    statement = template.format(t=relation)
    runs = [measure(backend, origin, objects, statement) for _ in range(samples)]
    for sample in runs:
        assert sample["output"] == str(value), (name, sample["output"], value)
        check(sample, scans=scans, manifests=TABLE_SHAPE[table][1],
              files=TABLE_SHAPE[table][0])
    walls = sorted(sample["wall_s"] for sample in runs)
    print(json.dumps({
        "case": "reader-reuse", "workload": name, "relation": relation,
        "requests": runs[0]["requests"], "wall_s": walls[len(walls) // 2],
        "wall_s_min": walls[0], "wall_s_max": walls[-1], "samples": len(runs),
    }), flush=True)
    return {
        "statement": statement,
        "expected": value,
        "requests": runs[0]["requests"],
        "bytes": runs[0]["bytes"],
        "product": runs[0]["product"],
        "wall_s": [sample["wall_s"] for sample in runs],
    }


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
    parser.add_argument("--receipt", help="write every workload's samples to this JSON file")
    parser.add_argument("--samples", type=int, default=1)
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()

    tag = "rr_" + uuid4().hex[:8]
    with tempfile.TemporaryDirectory() as scratch:
        tables = {
            "small": iceberg_table(Path(scratch) / "small", f"s3://warehouse/{tag}/small",
                                   uuid4(), [ids(1, 200)], files_per_manifest=1),
            "wide": iceberg_table(Path(scratch) / "wide", f"s3://warehouse/{tag}/wide",
                                  uuid4(), [ids(step * 100 + 1, step * 100 + 100) for step in range(12)],
                                  files_per_manifest=6),
        }
        objects = {path: body for bodies, _ in tables.values() for path, body in bodies.items()}
        routes = {f"/v1/namespaces/{tag}/tables/{name}": pointer for name, (_, pointer) in tables.items()}
        origin = Origin({"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {}}', **objects},
                        routes, args.latency_ms / 1000)
        with origin.serve() as endpoint:
            backend = Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                backend.must("\n".join([
                    "CREATE EXTENSION IF NOT EXISTS lakehouse;",
                    f"CREATE FOREIGN DATA WRAPPER {tag}_wrapper "
                    "HANDLER lakehouse.lakehouse_fdw_handler;",
                    f"CREATE SERVER {tag}_server FOREIGN DATA WRAPPER {tag}_wrapper OPTIONS "
                    f"(endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');",
                    f"CREATE USER MAPPING FOR CURRENT_USER SERVER {tag}_server OPTIONS "
                    "(s3_access_key 'fixture', s3_secret_key 'fixture-secret');",
                    *(f"SET {name} = {value};" for name, value in SETTINGS.items()),
                    *(f"CREATE FOREIGN TABLE {tag}_fdw_{name} (id bigint, v bigint) "
                      f"SERVER {tag}_server OPTIONS (table '{tag}.{name}');" for name in tables),
                    *(f"CREATE TABLE {tag}_managed_{name} (id bigint, v bigint) "
                      f"USING lakehouse WITH (write_mode='cow');" for name in tables),
                    *(f"SELECT lakehouse.attach_table('{tag}_managed_{name}', "
                      f"'{tag}.{name}', '{tag}_server');" for name in tables),
                ]))
                receipt = {
                    "environment": environment(backend),
                    "latency_ms": args.latency_ms,
                    "samples": args.samples,
                    "workloads": {},
                }
                for name in WORKLOADS:
                    for face in ("fdw", "managed"):
                        relation = f"{tag}_{face}_{WORKLOADS[name][0]}"
                        receipt["workloads"][f"{name}/{face}"] = run_workload(
                            backend, origin, objects, name, relation, args.samples)
            finally:
                try:
                    backend.run(f"DROP FOREIGN TABLE IF EXISTS {tag}_fdw_small, {tag}_fdw_wide CASCADE;"
                                f"DROP TABLE IF EXISTS {tag}_managed_small, {tag}_managed_wide CASCADE;"
                                f"DROP SERVER {tag}_server CASCADE; "
                                f"DROP FOREIGN DATA WRAPPER {tag}_wrapper;")
                finally:
                    backend.close()
    if args.receipt:
        Path(args.receipt).write_text(json.dumps(receipt, indent=1) + "\n")
        print(json.dumps({"case": "reader-reuse", "receipt": args.receipt}), flush=True)


if __name__ == "__main__":
    main()
