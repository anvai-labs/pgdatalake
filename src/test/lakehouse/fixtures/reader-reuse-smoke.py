"""Before/after smoke for lake reader request reuse (specs/lakehouse/23-reader-reuse.md).

An in-process origin serves the REST catalog and the object store and records
every request it receives. Each workload statement runs in ONE backend with
both ledgers reset before it, so the wire record, the product counters and the
rows of one statement can be reconciled. The same statement runs on both
faces: a foreign table and an attached managed table.

    python3 reader-reuse-smoke.py                      # CI: exact assertions, reuse off
    python3 reader-reuse-smoke.py --arm on             # CI: exact assertions, reuse on
    python3 reader-reuse-smoke.py --arm default        # CI: the defaults, set by nothing
    python3 reader-reuse-smoke.py --arm paired --receipt out.json --pairs 7 --latency-ms 10

`--arm off` asserts the request shape before reuse and `--arm on` the shape
the reuse settings are specified to produce: no HEAD on a file open (spec 23
§5) besides the sharing of §4. `--arm default` sets neither reuse setting
and asserts the same shape as `on`: `statement` and `on` are the defaults
(spec 23 §9). It first checks that premise where PostgreSQL keeps it, in
`pg_settings`: both settings at their default from the default source. Every
arm but `paired` then takes the way back (w13): after setting both off,
`RESET` and `SET ... = DEFAULT` must leave the defaults in force in the core
as well as in the settings, and so must the end of a transaction that set
them locally, by a rollback or by a commit.
`--arm paired` runs the off and on arms, one pair at a time in one backend,
and is the receipt the spec quotes.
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
import sys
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
# The reuse settings under test (spec 23), by arm: what the session sets for
# its workloads. `off` and `on` each set both; `default` sets neither and must
# produce the on arm's shape, because `statement` and `on` are the defaults
# (spec 23 §9). `paired` measures the other two alternately in one backend, so
# drift affects both equally. With the manifest-length open on (§5), a file
# open sends no HEAD. The way back (w13) is the one place that sets both off
# in the default arm too, only to return to the defaults.
ARMS = {
    "off": {"lakehouse.reuse_scope": "off", "lakehouse.skip_file_head": "off"},
    "on": {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on"},
    "default": {},
}
# The defaults the `default` arm relies on (spec 23 §9), and where they must
# come from: a role's or a database's setting or the configuration file would
# give the arm its values without the arm saying so.
DEFAULTS = {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on"}
SETTINGS_ROWS = ("SELECT name, setting, source FROM pg_settings WHERE name = "
                 "ANY(ARRAY['lakehouse.reuse_scope', 'lakehouse.skip_file_head']) "
                 "ORDER BY name;")
RESET = "SELECT lakehouse.request_stats_reset(); SELECT lakehouse.origin_stats_reset();"
LEDGERS = ("SELECT lakehouse.request_stats()::text; "
           "SELECT head_gets, whole_gets, range_gets, whole_bytes, range_bytes "
           "FROM lakehouse.origin_stats();")
# table: (data files at the first version, manifests)
TABLE_SHAPE = {"small": (1, 1), "beta_small": (1, 1), "wide": (12, 2)}
# table: (sum of id at each version)
TABLE_SUMS = {"small": (20100, 45150), "beta_small": (45050,), "wide": (720600,)}
# name: (fixture table, statement, expected value, scans, walks with reuse on,
#        the second table the statement reads, if any).
# A walk is one observation of a table: with reuse off every scan walks, with
# reuse on the scans of one statement share a walk. Every scan here opens the
# table's files (a bare count(*) would be answered from the manifests).
WORKLOADS = {
    "w1_short_read": ("small", "SELECT sum(id) FROM {t}", 20100, 1, 1, None),
    "w2_three_scans": ("small", "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id "
                                 "JOIN {t} c ON b.id = c.id", 200, 3, 1, None),
    "w3_wide_scan": ("wide", "SELECT sum(id) FROM {t}", 720600, 1, 1, None),
    "w8_nested_statement": ("small", "SELECT {fn}() + (SELECT sum(id) FROM {t}) "
                                      "+ (SELECT sum(id) FROM {t})", 60300, 3, 2, None),
    # one statement, two warehouses behind one catalog endpoint and token
    "w9_two_warehouses": ("small", "SELECT (SELECT sum(id) FROM {t}) "
                                        "+ (SELECT sum(id) FROM {u})", 65150, 2, 2,
                          "beta_small"),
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

    def __init__(self, objects, namespace, catalog, prefixes, latency):
        self.objects, self.latency = objects, latency
        # what loadTable answers for each table, by version, by warehouse
        self.versions = {}
        for warehouse, tables in catalog.items():
            prefix = prefixes.get(warehouse, "")
            route = f"/v1/{prefix + '/' if prefix else ''}namespaces/{namespace}/tables/"
            self.versions.update({route + name: pointers for name, pointers in tables.items()})
        # each warehouse's table-route prefix, as its config response names it
        self.prefixes = prefixes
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
                elif self.path.startswith("/v1/config?"):
                    warehouse = self.path.split("warehouse=", 1)[1].split("&", 1)[0]
                    prefix = origin.prefixes.get(warehouse, "")
                    overrides = {"prefix": prefix} if prefix else {}
                    data = json.dumps({"defaults": {}, "overrides": overrides}).encode()
                    status = 200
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


def classify(requests, objects, failures=0):
    """Count and size the requests a statement issued, by what they asked for.
    The origin refuses none of them unless `failures` says so."""
    counts, sizes = Counter(), Counter()
    refused = 0
    for method, path, byte_range, status, size in requests:
        if status not in (200, 206):
            refused += 1
            assert refused <= failures, (method, path, status)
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


def measure(backend, origin, objects, statement, scopes=0, failures=0):
    """Run one statement in the backend and reconcile wire and ledgers.
    `scopes` is how many reader scopes may be live once it has completed,
    `failures` how many requests the origin may refuse."""
    mark = len(origin.requests)
    backend.must(RESET)
    started = time.perf_counter()
    output = backend.run(statement)
    wall = time.perf_counter() - started
    ledger, origin_counts = backend.must(LEDGERS).splitlines()
    head, whole, ranges, whole_bytes, range_bytes = map(int, origin_counts.split("|"))
    requests, sizes = classify(origin.requests[mark:], objects, failures)
    stats = json.loads(ledger)
    assert stats["read_scopes"] == scopes, (stats, "live reader scopes after the statement")
    return {
        "statement": statement,
        "output": output,
        "scopes": scopes,
        "wall_s": wall,
        "requests": requests,
        "bytes": sizes,
        "product": {
            "request_stats": stats,
            "head_gets": head, "whole_gets": whole, "range_gets": ranges,
            "whole_bytes": whole_bytes, "range_bytes": range_bytes,
        },
    }


def check(sample, scans, walks, manifests, files, skip_head):
    """The request shape of one statement: `scans` of tables with `manifests`
    manifests that open `files` data files per scan, making `walks`
    independent observations. Each scan sends a HEAD per file it opens,
    unless it trusts the manifest's lengths (spec 23 §5): then none."""
    requests = sample["requests"]
    expected = {
        "catalog_config": walks, "catalog_load_table": walks, "metadata_whole": walks,
        "manifest_list": walks, "manifest": walks * manifests,
        "data_head": 0 if skip_head else scans * files,
        "footer_range": 2 * walks * files, "data_range": walks * files, "data_whole": 0,
    }
    for kind, count in expected.items():
        assert requests[kind] == count, (kind, requests, expected)
    stats = sample["product"]["request_stats"]
    assert stats["catalog_config_gets"] == requests["catalog_config"], (stats, requests)
    assert stats["catalog_load_table_gets"] == requests["catalog_load_table"], (stats, requests)
    assert stats["catalog_list_gets"] == 0, stats
    assert stats["read_scopes"] == sample["scopes"], (stats, "a scope outlived its statement")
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


def set_arm(backend, arm):
    """Set every reuse setting as `arm` means it, explicitly."""
    backend.must("\n".join(f"SET {name} = '{value}';" for name, value in ARMS[arm].items()))


def check_defaults(backend):
    """Both reuse settings are at their default, and the default is where they
    got it (`pg_settings`' `source`): the premise of the `default` arm, and of
    every way back to the defaults. Returns what `pg_settings` showed."""
    rows = backend.must(SETTINGS_ROWS).splitlines()
    seen = dict((name, (setting, source)) for name, setting, source in
                (row.split("|") for row in rows))
    assert seen == {name: (value, "default") for name, value in DEFAULTS.items()}, (
        "the reuse settings are not at their defaults from the default source", seen)
    return rows


def reuses(arm):
    """The shape an arm is specified to produce: every arm's but `off` shares
    a walk between the scans of one statement and sends no HEAD on a file
    open. The `default` arm sets nothing and is held to the same shape:
    `statement` and `on` are the defaults (spec 23 §9)."""
    return arm != "off"


def run_workload(backend, origin, objects, name, relation, function, arm, samples):
    """Run one workload `samples` times; every run must return the expected
    value and have the request shape its arm is specified to produce."""
    table, template, value, scans, shared_walks, other = WORKLOADS[name]
    statement = template.format(t=relation, fn=function,
                                u=relation.replace("_small", "_beta_small"))
    runs = [measure(backend, origin, objects, statement) for _ in range(samples)]
    files, manifests = TABLE_SHAPE[table]
    walks = shared_walks if reuses(arm) else scans
    for sample in runs:
        assert sample["output"] == str(value), (name, sample["output"], value)
        check(sample, scans=scans, walks=walks, manifests=manifests, files=files,
              skip_head=reuses(arm))
    return report(name, relation, runs)


def run_paired(backend, origin, objects, name, relation, function, pairs):
    """`pairs` samples of each arm, taken alternately in one backend."""
    table, template, value, scans, shared_walks, other = WORKLOADS[name]
    statement = template.format(t=relation, fn=function,
                                u=relation.replace("_small", "_beta_small"))
    files, manifests = TABLE_SHAPE[table]
    runs = {"off": [], "on": []}
    for pair in range(pairs):
        # which arm goes first alternates too
        order = ("off", "on") if pair % 2 == 0 else ("on", "off")
        for arm in order:
            # each setting under test: this arm's value, set explicitly
            # (the off arm sets both off)
            set_arm(backend, arm)
            sample = measure(backend, origin, objects, statement)
            assert sample["output"] == str(value), (name, arm, sample["output"], value)
            check(sample, scans=scans, walks=shared_walks if reuses(arm) else scans,
                  manifests=manifests, files=files, skip_head=reuses(arm))
            runs[arm].append(sample)
    return {arm: report(f"{name}/{arm}", relation, samples) for arm, samples in runs.items()}


# count(*) check. table: (rows at the head, rows at snapshot 1 or None,
# data files at the head, manifests at the head). The pinned table's second
# snapshot appended 100 rows to snapshot 1's 200.
COUNT_TABLES = {"small": (200, None, 1, 1), "wide": (1200, None, 12, 2), "pinned": (300, 200, 2, 2)}


def iceberg_history(directory, location, table_uuid, snapshots, files_per_manifest):
    """Like iceberg_table, with one append snapshot per member of `snapshots`
    (each a list of row groups): a snapshot's manifest list names every data
    manifest of the table at that snapshot. Returns the origin's objects and
    the pointer to the latest metadata."""
    directory.mkdir()
    schema = {"type": "struct", "schema-id": 0, "fields": FIELDS}
    manifests = []
    snapshots_meta = []
    files = 0
    for snapshot, groups in enumerate(snapshots, start=1):
        added = []
        for rows in groups:
            files += 1
            data = directory / f"data-{files}.parquet"
            write_parquet(data, FIELDS, rows)
            added.append((data, len(rows)))
        first_manifest = len(manifests)
        for first in range(0, len(added), files_per_manifest):
            named = added[first:first + files_per_manifest]
            number = first_manifest + first // files_per_manifest + 1
            manifest = directory / f"s{snapshot}-manifest-{number}.avro"
            write_avro(manifest, MANIFEST_SCHEMA, {
                "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
                "partition-spec-id": "0", "format-version": "2", "content": "data",
            }, [{
                "status": 1, "snapshot_id": snapshot,
                "data_file": {"content": 0, "file_path": f"{location}/{data.name}",
                              "file_format": "PARQUET", "record_count": rows, "partition": {},
                              "file_size_in_bytes": data.stat().st_size},
            } for data, rows in named])
            manifests.append({
                "manifest_path": f"{location}/{manifest.name}",
                "manifest_length": manifest.stat().st_size,
                "partition_spec_id": 0, "content": 0, "sequence_number": number,
                "min_sequence_number": number, "added_snapshot_id": snapshot,
                "added_files_count": len(named), "existing_files_count": 0,
                "deleted_files_count": 0, "added_rows_count": sum(rows for _, rows in named),
                "existing_rows_count": 0, "deleted_rows_count": 0,
            })
        listing = directory / f"snap-{snapshot}.avro"
        write_avro(listing, MANIFEST_LIST_SCHEMA, {
            "snapshot-id": str(snapshot),
            "parent-snapshot-id": str(snapshot - 1) if snapshot > 1 else "null",
            "sequence-number": str(snapshot),
            "format-version": "2",
        }, manifests)
        entry = {
            "snapshot-id": snapshot, "sequence-number": snapshot, "schema-id": 0,
            "timestamp-ms": snapshot, "manifest-list": f"{location}/{listing.name}",
            "summary": {"operation": "append"},
        }
        if snapshot > 1:
            entry["parent-snapshot-id"] = snapshot - 1
        snapshots_meta.append(entry)
    current = len(snapshots)
    metadata = directory / f"{current:05d}-{current}.metadata.json"
    metadata.write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location,
        "last-sequence-number": len(manifests), "last-updated-ms": current, "last-column-id": 2,
        "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
        "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "current-snapshot-id": current,
        "refs": {"main": {"type": "branch", "snapshot-id": current}},
        "snapshots": snapshots_meta,
        "snapshot-log": [{"snapshot-id": s["snapshot-id"], "timestamp-ms": s["timestamp-ms"]}
                         for s in snapshots_meta],
    }))
    prefix = location.removeprefix("s3://")
    return ({f"/{prefix}/{path.name}": path.read_bytes()
             for path in directory.iterdir()},
            f"{location}/{metadata.name}")


def run_count_star(backend, origin, objects, relation, face, value, manifests, files, pin=None,
                   skip_head=False):
    """One `SELECT count(*)` must return the table's row count at the head or
    at `pin`. The foreign table answers from the manifests and opens no data
    file. The managed table runs the ordinary aggregate, which opens every
    file a scan of the table opens: a count must agree with a scan, so it can
    never cost fewer requests than that answer needs. The product ledgers
    must equal the wire record, as for the workloads."""
    statement = f"SELECT count(*) FROM {relation}"
    if pin is not None:
        if face == "fdw":
            statement += f" FOR VERSION AS OF {pin}"
        else:
            backend.must("UPDATE lakehouse.managed_tables "
                         f"SET snapshot_id = '{pin}' WHERE relid = '{relation}'::regclass")
    sample = measure(backend, origin, objects, statement)
    key = f"{relation} ({face}{'' if pin is None else f', pin {pin}'})"
    requests = sample["requests"]
    assert sample["output"] == str(value), (key, sample["output"], value, requests)
    expected = {"catalog_config": 1, "catalog_load_table": 1, "metadata_whole": 1,
                "manifest_list": 1, "manifest": manifests, "data_whole": 0}
    if face == "fdw":
        expected.update(data_head=0, footer_range=0, data_range=0)
    else:
        # a HEAD each unless the manifest-length open is on (spec 23 §5)
        expected.update(data_head=0 if skip_head else files, footer_range=2 * files)
    for kind, count in expected.items():
        assert requests[kind] == count, (key, kind, requests, expected)
    assert requests["data_range"] >= (0 if face == "fdw" else 1), (key, requests)
    stats = sample["product"]["request_stats"]
    assert stats["catalog_config_gets"] == requests["catalog_config"], (key, stats, requests)
    assert stats["catalog_load_table_gets"] == requests["catalog_load_table"], (key, stats, requests)
    assert stats["catalog_list_gets"] == 0, (key, stats)
    product = sample["product"]
    assert product["whole_gets"] == sum(requests[k] for k in
                                        ("metadata_whole", "manifest_list", "manifest")), (key, product)
    assert product["head_gets"] == requests["data_head"], (key, product)
    assert product["range_gets"] == requests["footer_range"] + requests["data_range"], (key, product)
    print(json.dumps({"case": "count-star", "relation": relation, "face": face, "pin": pin,
                      "requests": requests}), flush=True)
    if face == "managed" and pin is not None:
        backend.must("UPDATE lakehouse.managed_tables "
                     f"SET snapshot_id = NULL WHERE relid = '{relation}'::regclass")
    return {
        "statement": statement,
        "expected": value,
        "requests": requests,
        "bytes": sample["bytes"],
        "product": sample["product"],
    }


def run_count_stars(backend, origin, objects, tag, skip_head):
    """count(*) on both faces at the head of every table, then at snapshot 1
    of the two-snapshot table: a count must agree with a scan of the same
    table, whatever face it is read through."""
    counts = {}
    for name, (head, snapshot, files, manifests) in COUNT_TABLES.items():
        for face in ("fdw", "managed"):
            relation = f"{tag}_{face}_{name}"
            samples = counts.setdefault(name, {})
            samples[face] = run_count_star(backend, origin, objects, relation, face, head,
                                           manifests, files, skip_head=skip_head)
            if snapshot is not None:
                samples[f"{face}@1"] = run_count_star(backend, origin, objects, relation, face,
                                                      snapshot, 1, 1, pin=1, skip_head=skip_head)
    return counts


def scans_outside_executor(backend, origin, objects, relations, unanalyzed, scopes):
    """ANALYZE and a planner estimate open their scans outside the executor.
    They walk the catalog even with a cursor open, and walk no less for it:
    between a cursor's fetches its scope is not running, and nothing that is
    not the cursor's statement may use it. Both run with the settings on
    (spec 23 §5: a file open sends no HEAD). That holds for ANALYZE of either
    face, the table the cursor reads included. ANALYZE of a foreign table
    asks the catalog twice (the planner's size estimate and the sample), of a
    managed table once (the sample). The planner asks the catalog only for a
    table without local statistics, so its check, `unanalyzed`, reads a
    table ANALYZE has not touched. `scopes` is how many scopes are live."""
    analyzed = {}
    for relation, walks in relations.items():
        sample = measure(backend, origin, objects, f"ANALYZE {relation}", scopes)
        assert "ERROR" not in sample["output"], sample["output"]
        for kind in ("catalog_config", "catalog_load_table", "metadata_whole"):
            assert sample["requests"][kind] == walks, (relation, sample["requests"])
        analyzed[relation] = sample["requests"]
    planned = None
    if unanalyzed:
        planned = measure(backend, origin, objects,
                          "SET lakehouse.plan_rows_mode = 'metadata'; "
                          f"EXPLAIN SELECT * FROM {unanalyzed}; RESET lakehouse.plan_rows_mode;",
                          scopes)
        assert planned["requests"]["catalog_config"] == 1, planned["requests"]
        assert planned["requests"]["catalog_load_table"] == 1, planned["requests"]
    return {"analyze": analyzed, "plan": planned["requests"] if planned else None}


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
    check(before, scans=1, walks=1, manifests=1, files=1, skip_head=True)
    for sample in runs:
        assert sample["output"] == "45150", "a statement observed an earlier statement's table"
        # the commit carried the first manifest forward and added one file
        check(sample, scans=1, walks=1, manifests=2, files=2, skip_head=True)
    return {"before_commit": before["output"], "after_commit": report(
        "w6_statement_after_a_blind_commit", relation, runs)}


def probe_cursor(backend, origin, objects, relation, tag, unanalyzed=()):
    """A cursor holds the session it opened with, from DECLARE to CLOSE, and
    its scope stays as long. Between its fetches that scope is not running,
    so nothing else may use it: a scan outside the executor on either face,
    or a statement that failed inside a savepoint (which never gets its
    executor's end). A foreign-table cursor opens its scan when it is
    declared and keeps that snapshot across another engine's commit; a
    managed one opens at its first fetch, in the cursor's own scope even
    when a later statement does the fetching. `unanalyzed` names, in order, a
    table without local statistics for each of the planner's checks. Each
    statement here is its own psql round trip, so the cursor needs an
    explicit transaction."""
    origin.point("small", 0)
    face = "managed" if "_managed_" in relation else "fdw"
    # the table the cursor reads, on both faces
    analyzed = {f"{tag}_fdw_small": 2, f"{tag}_managed_small": 1}
    # A statement that fails inside a savepoint, after its own scan, never
    # gets its executor's end. Checked before the COMMIT: a commit would end
    # the scope whatever removed it. The ledger statement that reads the
    # count runs inside the same transaction.
    failed = measure(backend, origin, objects,
                     f"BEGIN; SAVEPOINT {tag}_s; SELECT {tag}_{face}_broken(); "
                     f"ROLLBACK TO SAVEPOINT {tag}_s;")
    assert "raised after a scan" in failed["output"], failed["output"]
    outside_after_failure = scans_outside_executor(backend, origin, objects, analyzed,
                                                   next(iter(unanalyzed), None), 0)
    # The probes run with the settings on, so a file open sends no HEAD
    # (spec 23 §5). ANALYZE opened each table's file once, itself: two footer
    # ranges that reached the origin.
    for table, requests in outside_after_failure["analyze"].items():
        assert requests["data_head"] == 0 and requests["footer_range"] == 2, (
            "ANALYZE did not open the file itself", table, requests)
    backend.must("COMMIT;")

    opened = 0 if face == "managed" else 1
    declared = measure(backend, origin, objects,
                       f"BEGIN; DECLARE {tag}_cur CURSOR FOR SELECT sum(id) FROM {relation}",
                       scopes=1)
    check(declared, scans=opened, walks=opened, manifests=1, files=0,
              skip_head=True)
    # A DO block is not an executor statement: it has no scope of its own,
    # so from it the count is the cursors the transaction holds open.
    from_do = measure(backend, origin, objects,
                      "DO $$ BEGIN RAISE NOTICE 'live=%', "
                      "lakehouse.request_stats()->>'read_scopes'; END $$;", scopes=1)
    assert "live=1" in from_do["output"], from_do["output"]
    first = None
    nested = None
    if face == "managed":
        # The cursor's first fetch opens its scan: the statement is running
        # again, and the open is its own. Also when a later statement does the
        # fetching: that statement's scan and the cursor's are two.
        # (in the transaction already open: the first cursor is declared)
        nested = measure(backend, origin, objects,
                         f"DECLARE {tag}_n CURSOR FOR SELECT sum(id) FROM {relation}; "
                         f"SELECT (SELECT sum(id) FROM {relation}) + {tag}_fetch('{tag}_n'); "
                         f"CLOSE {tag}_n;", scopes=1)
        assert nested["output"] == "20101", nested["output"]
        for kind in ("catalog_config", "catalog_load_table", "metadata_whole"):
            assert nested["requests"][kind] == 2, (kind, nested["requests"])
        first = measure(backend, origin, objects, f"FETCH 1 IN {tag}_cur;", scopes=1)
        check(first, scans=1, walks=1, manifests=1, files=1, skip_head=True)
        assert first["output"] == "20100", first["output"]
    origin.point("small", 1)
    # The cursor's scope stays, and only the cursor's statement uses it:
    # another engine has committed, and ANALYZE reads what it finds itself.
    outside_while_open = scans_outside_executor(backend, origin, objects, analyzed,
                                                next(iter(unanalyzed[1:]), None), 1)
    # ANALYZE opened each table's file twice, itself: two opens are four
    # footer ranges that reached the origin, and no HEAD, the probes running
    # with the settings on (spec 23 §5). The managed cursor's fetch cached
    # those very ranges under its own handle; a scan that joined it would
    # have sent none.
    for table, requests in outside_while_open["analyze"].items():
        assert requests["data_head"] == 0 and requests["footer_range"] == 4, (
            "ANALYZE read the cursor's old snapshot", table, requests)
    fetched = measure(backend, origin, objects,
                      f"FETCH 1 IN {tag}_cur; CLOSE {tag}_cur; COMMIT;")
    after = measure(backend, origin, objects, f"SELECT sum(id) FROM {relation}")
    origin.point("small", 0)
    expected = "" if face == "managed" else "20100"
    assert fetched["output"] == expected, ("the cursor left the snapshot it opened with",
                                           fetched["output"])
    assert fetched["requests"]["catalog_config"] == 0, fetched["requests"]
    assert after["output"] == "45150", ("a statement reused the closed cursor's scope",
                                        after["output"])
    check(after, scans=1, walks=1, manifests=2, files=2, skip_head=True)
    return {"failed_statement": failed["output"].strip(),
            "scopes_seen_from_a_do_block": "live=1",
            "scans_outside_executor_after_failure": outside_after_failure,
            "declared": declared["requests"],
            "fetched_from_inside_a_later_statement": nested["requests"] if nested else None,
            "first_fetch": first["requests"] if first else None,
            "scans_outside_executor_while_open": outside_while_open,
            "fetched": fetched["output"], "fetched_requests": fetched["requests"],
            "after": after["output"]}


def probe_many_cursors(backend, origin, objects, relation, tag, count=70):
    """However many cursors a transaction holds open, each keeps its scope
    until it is closed, a statement in between ends exactly its own, and
    closing one cursor ends that cursor's scope and no other's."""
    origin.point("small", 0)
    declares = " ".join(f"DECLARE {tag}_c{i} CURSOR FOR SELECT sum(id) FROM {relation};"
                        for i in range(count))
    opened = measure(backend, origin, objects, f"BEGIN; {declares}", scopes=count)
    assert opened["requests"]["catalog_config"] == count, opened["requests"]
    between = [measure(backend, origin, objects, f"SELECT sum(id) FROM {relation}", scopes=count)
               for _ in range(3)]
    one_closed = measure(backend, origin, objects, f"CLOSE {tag}_c0;", scopes=count - 1)
    rest = " ".join(f"CLOSE {tag}_c{i};" for i in range(1, count))
    closed = measure(backend, origin, objects, f"{rest} COMMIT;")
    origin.point("small", 0)
    return {"cursors": count, "opened": opened["requests"]["catalog_config"],
            "statements_between": len(between), "after_closing_one": one_closed["scopes"],
            "after_closing_all": closed["scopes"]}


def probe_failed_planner_estimate(backend, origin, objects, gone, missing):
    """A planner estimate that fails is skipped, not raised: the statement goes
    on with the default estimate. It leaves no scope behind, whether the
    catalog cannot be reached or does not know the table. The count is read
    inside the transaction: a commit would end a leaked scope whatever
    removed it."""
    def estimate(relation, failures):
        planned = measure(backend, origin, objects,
                          "BEGIN; SET lakehouse.plan_rows_mode = 'metadata'; "
                          f"EXPLAIN SELECT * FROM {relation}; RESET lakehouse.plan_rows_mode;",
                          failures=failures)
        assert "Foreign Scan" in planned["output"], planned["output"][-300:]
        assert "rows=1000" in planned["output"], ("a failed estimate was used",
                                                  planned["output"][-300:])
        return planned

    try:
        estimate(gone, 0)
        unknown = estimate(missing, 1)
        # the origin is the catalog asked here: the attempt reached it
        assert unknown["requests"]["catalog_config"] == 1, unknown["requests"]
        assert unknown["requests"]["catalog_load_table"] == 1, unknown["requests"]
    finally:
        backend.must("ROLLBACK;")
    return {"unreachable_catalog": "skipped, rows=1000",
            "unknown_table": unknown["requests"], "scopes_after": 0}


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


def build_world(tag, scratch, latency):
    """The tables and the origin: one table that gets a second version, a
    twelve-file table, a table with two snapshots, and a second warehouse's
    table with its own data."""
    tables = {
        "small": iceberg_table(scratch / "small", f"s3://warehouse/{tag}/small", uuid4(),
                              [ids(1, 200)], files_per_manifest=1, commit=[[ids(201, 300)]]),
        "wide": iceberg_table(scratch / "wide", f"s3://warehouse/{tag}/wide", uuid4(),
                             [ids(step * 100 + 1, step * 100 + 100) for step in range(12)],
                             files_per_manifest=6),
    }
    # two snapshots: 200 rows, then 100 more; count(*) is checked at both.
    # The origin names one pointer per version; this table has one.
    history = iceberg_history(scratch / "pinned", f"s3://warehouse/{tag}/pinned", uuid4(),
                              [[ids(1, 200)], [ids(201, 300)]], files_per_manifest=1)
    tables["pinned"] = (history[0], [history[1]])
    beta = iceberg_table(scratch / "beta_small", f"s3://warehouse/{tag}/beta_small", uuid4(),
                        [ids(401, 500)], files_per_manifest=1)
    catalog = {"smoke": {name: pointers for name, (_, pointers) in tables.items()},
               "beta": {"beta_small": beta[1]}}
    for name, sums in TABLE_SUMS.items():
        pointers = beta[1] if name == "beta_small" else tables[name][1]
        assert len(pointers) == len(sums), name
    objects = {path: body for bodies, _ in tables.values() for path, body in bodies.items()}
    objects.update(beta[0])
    origin = Origin(objects, namespace=tag, catalog=catalog, prefixes={"beta": "beta"},
                    latency=latency)
    for name in ("small", "wide", "beta_small", "pinned"):
        origin.point(name, 0)
    return objects, origin


def create_objects(backend, endpoint, tag, settings):
    """The wrapper, two servers (two warehouses behind one endpoint), the read
    role's mappings, the tables of both faces, and the probe functions."""
    backend.must("\n".join([
        "CREATE EXTENSION IF NOT EXISTS lakehouse;",
        "CREATE EXTENSION IF NOT EXISTS plpgsql;",
        f"CREATE FOREIGN DATA WRAPPER {tag}_wrapper "
        "HANDLER lakehouse.lakehouse_fdw_handler;",
        *(f"CREATE SERVER {tag}_{name}_server FOREIGN DATA WRAPPER {tag}_wrapper "
          f"OPTIONS (endpoint '{endpoint}', warehouse '{warehouse}', "
          f"s3_endpoint '{endpoint}');" for name, warehouse in
          (("alpha", "smoke"), ("beta", "beta"))),
        # a catalog nobody answers: a planner estimate against it is skipped
        f"CREATE SERVER {tag}_dead_server FOREIGN DATA WRAPPER {tag}_wrapper "
        "OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'smoke', "
        "s3_endpoint 'http://127.0.0.1:9');",
        *(f"CREATE USER MAPPING FOR CURRENT_USER SERVER {tag}_{name}_server OPTIONS "
          "(s3_access_key 'fixture', s3_secret_key 'fixture-secret');"
          for name in ("alpha", "beta", "dead")),
        *(f"SET {name} = '{value}';" for name, value in settings.items()),
        *(f"CREATE FOREIGN TABLE {tag}_fdw_{name} (id bigint, v bigint) "
          f"SERVER {tag}_{server}_server OPTIONS (table '{tag}.{table}');"
          for name, server, table in (("small", "alpha", "small"), ("wide", "alpha", "wide"),
                                      ("beta_small", "beta", "beta_small"),
                                      ("pinned", "alpha", "pinned"),
                                      # a catalog nobody answers, and a table the catalog
                                      # does not know: a planner estimate against either
                                      # is skipped
                                      ("gone", "dead", "gone"),
                                      ("missing", "alpha", "missing"))),
        *(f"CREATE TABLE {tag}_managed_{name} (id bigint, v bigint) "
          f"USING lakehouse WITH (write_mode='cow');" for name in
          ("small", "wide", "beta_small", "pinned")),
        *(f"SELECT lakehouse.attach_table('{tag}_managed_{name}', "
          f"'{tag}.{name}', '{tag}_{server}_server');"
          for name, server in (("small", "alpha"), ("wide", "alpha"),
                               ("beta_small", "beta"), ("pinned", "alpha"))),
        *(f"CREATE FUNCTION {tag}_{face}_fn() RETURNS bigint LANGUAGE plpgsql AS $$ "
          f"BEGIN RETURN (SELECT sum(id) FROM {tag}_{face}_small); END $$;"
          for face in ("fdw", "managed")),
        *(f"CREATE FUNCTION {tag}_{face}_broken() RETURNS bigint LANGUAGE plpgsql AS $$ "
          f"DECLARE n bigint; BEGIN SELECT sum(id) INTO n FROM {tag}_{face}_small; "
          f"RAISE EXCEPTION 'raised after a scan'; END $$;"
          for face in ("fdw", "managed")),
        # fetches a cursor by name from inside the statement that calls it
        f"CREATE FUNCTION {tag}_fetch(name text) RETURNS bigint LANGUAGE plpgsql AS $$ "
        f"BEGIN EXECUTE format('FETCH 1 IN %I', name); RETURN 1; END $$;",
    ]))


def drop_objects(backend, tag):
    backend.run(f"DROP FOREIGN TABLE IF EXISTS {tag}_fdw_small, {tag}_fdw_wide, "
                f"{tag}_fdw_beta_small, {tag}_fdw_gone, {tag}_fdw_missing, "
                f"{tag}_fdw_pinned CASCADE;"
                f"DROP TABLE IF EXISTS {tag}_managed_small, {tag}_managed_wide, "
                f"{tag}_managed_beta_small, {tag}_managed_pinned CASCADE;"
                f"DROP FUNCTION IF EXISTS {tag}_fdw_fn, {tag}_managed_fn, "
                f"{tag}_fdw_broken, {tag}_managed_broken, {tag}_fetch(text);"
                f"DROP SERVER {tag}_alpha_server, {tag}_beta_server, {tag}_dead_server CASCADE; "
                f"DROP FOREIGN DATA WRAPPER {tag}_wrapper;")


def probe_way_back(backend, origin, objects, relation):
    """The way back to the defaults (spec 23 §9) reaches the core as well as
    the setting. After a session set both reuse settings off, `RESET` and
    `SET ... = DEFAULT` must leave the defaults in force, and so must the end
    of a transaction that set them locally, whether it rolls back or commits.
    After each, `pg_settings` must show both settings at their default from
    the default source, and a statement must then have the defaults' shape.
    Inside the transaction the same statement has the shape with both off, so
    the local settings are known to have reached the core before the
    transaction ended. A hook that stopped short of the default would leave
    the setting reading `statement` and `on` while the core still shares
    nothing and sends a HEAD."""
    table, template, value, scans, _, _ = WORKLOADS["w2_three_scans"]
    statement = template.format(t=relation)
    files, manifests = TABLE_SHAPE[table]
    local = ("SET LOCAL lakehouse.reuse_scope = off; "
             "SET LOCAL lakehouse.skip_file_head = off; ")

    def defaults_again(name, found, **extra):
        """Both settings back at their default from the default source, and
        the statement with the defaults' shape: three scans of one table, one
        walk and no HEAD."""
        rows = check_defaults(backend)
        sample = measure(backend, origin, objects, statement)
        assert sample["output"] == str(value), (name, sample["output"], value)
        check(sample, scans=scans, walks=1, manifests=manifests, files=files, skip_head=True)
        found[f"w13_way_back/{name}"] = dict(
            report(f"w13_way_back/{name}", relation, [sample]), settings=rows, **extra)

    found = {}
    for name, way in (
        ("reset", "RESET lakehouse.reuse_scope; RESET lakehouse.skip_file_head;"),
        ("set_default", "SET lakehouse.reuse_scope = DEFAULT; "
                        "SET lakehouse.skip_file_head = DEFAULT;"),
    ):
        set_arm(backend, "off")
        backend.must(way)
        defaults_again(name, found)
    for name, end in (("rolled_back_set_local", "ROLLBACK;"),
                      ("committed_set_local", "COMMIT;")):
        check_defaults(backend)
        inside = measure(backend, origin, objects, f"BEGIN; {local}{statement}")
        assert inside["output"] == str(value), (name, inside["output"], value)
        # three scans, three walks and a HEAD per file: both settings are off
        check(inside, scans=scans, walks=scans, manifests=manifests, files=files,
              skip_head=False)
        backend.must(end)
        defaults_again(name, found, inside=inside["requests"])
    return found


def run_probes(backend, origin, objects, tag, samples, arm):
    """The probes run with the settings on, so that they can catch reuse and a
    HEAD: set explicitly, except in the default arm, which sets neither and
    must see the same shape. The paired arm is a receipt: it takes no way
    back."""
    if arm != "default":
        set_arm(backend, "on")
    found = {}
    for face in ("fdw", "managed"):
        found[f"w6_after_blind_commit/{face}"] = probe_next_statement(
            backend, origin, objects, f"{tag}_{face}_small", "on", samples)
    for face in ("fdw", "managed"):
        # the planner's checks read tables without local statistics: one per
        # check, so the second cursor's probe has none left to give
        fresh = (f"{tag}_fdw_wide", f"{tag}_fdw_beta_small") if face == "fdw" else ()
        found[f"w5_cursor_and_scans_outside_the_executor/{face}"] = probe_cursor(
            backend, origin, objects, f"{tag}_{face}_small", tag, fresh)
    found["w10_many_cursors"] = probe_many_cursors(backend, origin, objects,
                                                   f"{tag}_fdw_small", tag)
    found["w11_failed_planner_estimate"] = probe_failed_planner_estimate(
        backend, origin, objects, f"{tag}_fdw_gone", f"{tag}_fdw_missing")
    if arm != "paired":
        found.update(probe_way_back(backend, origin, objects, f"{tag}_fdw_small"))
    return found


def main():
    if not __debug__:
        raise RuntimeError("the reader-reuse smoke requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm", choices=sorted(ARMS) + ["paired"], default="off")
    parser.add_argument("--receipt", help="write every workload's samples to this JSON file")
    parser.add_argument("--samples", type=int, default=1, help="samples per arm")
    parser.add_argument("--pairs", type=int, default=5,
                        help="pairs of samples in --arm paired (which arm goes first alternates)")
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()
    paired = args.arm == "paired"
    arm = args.arm
    settings = {**SETTINGS, **ARMS.get(args.arm, {})}

    tag = "rr_" + uuid4().hex[:8]
    scratch = Path(tempfile.mkdtemp(prefix="reader-reuse-"))
    try:
        objects, origin = build_world(tag, scratch, args.latency_ms / 1000)
        with origin.serve() as endpoint:
            backend = Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                create_objects(backend, endpoint, tag, settings)
                # The default arm sets neither reuse setting, and nothing else
                # may have: its premise is checked before anything runs.
                if arm == "default":
                    check_defaults(backend)
                receipt = {
                    "environment": environment(backend),
                    "arm": args.arm,
                    "settings": settings,
                    "settings_sources": backend.must(SETTINGS_ROWS).splitlines(),
                    "latency_ms": args.latency_ms,
                    "samples": args.samples,
                    "pairs": args.pairs if paired else 0,
                    "workloads": {},
                }
                workloads = receipt["workloads"]
                for name in WORKLOADS:
                    for face in ("fdw", "managed"):
                        relation = f"{tag}_{face}_{WORKLOADS[name][0]}"
                        function = f"{tag}_{face}_fn"
                        if paired:
                            workloads[f"{name}/{face}"] = run_paired(
                                backend, origin, objects, name, relation, function, args.pairs)
                        else:
                            workloads[f"{name}/{face}"] = run_workload(
                                backend, origin, objects, name, relation, function,
                                args.arm, args.samples)
                workloads.update(run_probes(backend, origin, objects, tag, args.samples, arm))
                # The probes ran with the settings on. count(*) runs with this
                # arm's settings again, set explicitly: the paired arm, which
                # selects none, sets both off. The default arm sets neither,
                # here as anywhere.
                if arm != "default":
                    set_arm(backend, "off" if paired else arm)
                receipt["count_star"] = run_count_stars(
                    backend, origin, objects, tag, reuses("off" if paired else arm))
            finally:
                # A failed run must not hide behind its own cleanup, and a
                # failed cleanup must not pass for a clean one.
                try:
                    drop_objects(backend, tag)
                except (OSError, ValueError, RuntimeError) as cleanup:
                    print(f"reader-reuse: cleanup failed, objects named {tag}_* may remain: "
                          f"{cleanup}", file=sys.stderr, flush=True)
                try:
                    backend.close()
                except (OSError, ValueError, RuntimeError) as close:
                    print(f"reader-reuse: could not close the backend: {close}",
                          file=sys.stderr, flush=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if args.receipt:
        Path(args.receipt).write_text(json.dumps(receipt, indent=1) + "\n")
        print(json.dumps({"case": "reader-reuse", "receipt": args.receipt}), flush=True)


if __name__ == "__main__":
    main()
