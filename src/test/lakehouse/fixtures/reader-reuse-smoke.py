"""Before/after smoke for lake reader request reuse (specs/lakehouse/23-reader-reuse.md).

An in-process origin serves the REST catalog and the object store and records
every request it receives. Each workload statement runs in ONE backend with
both ledgers reset before it, so the wire record, the product counters and the
rows of one statement can be reconciled. The same statement runs on both
faces: a foreign table and an attached managed table.

    python3 reader-reuse-smoke.py                      # CI: exact assertions, reuse off
    python3 reader-reuse-smoke.py --arm on             # CI: exact assertions, reuse on
    python3 reader-reuse-smoke.py --arm validate       # CI: exact assertions, validated reuse
    python3 reader-reuse-smoke.py --arm default        # CI: the defaults, set by nothing
    python3 reader-reuse-smoke.py --arm paired --receipt out.json --pairs 3 --latency-ms 10

`--arm off` asserts the request shape before reuse and `--arm on` the shape
the reuse settings are specified to produce: no HEAD on a file open (spec 23
§5) besides the sharing of §4. `--arm validate` adds the validated reuse of
stored metadata (§6) on top: every metadata read is a one-byte conditional
GET of bytes an earlier statement stored, answered 304, and the walk is
otherwise the on arm's. `--arm default` sets none of the three reuse
settings and asserts the same shape as `on`: `statement` and `on` are the
defaults (spec 23 §9), and the third setting's default changes no shape
(§6). It first checks that premise where PostgreSQL keeps
it, in `pg_settings`: all three settings at their default from the default
source. Every arm but `paired` then takes the way back (w13): after setting
the two settings of §9 off, `RESET` and `SET ... = DEFAULT` must leave the
defaults in force in the core as well as in the settings, and so must the
end of a transaction that set them locally, by a rollback or by a commit.
`--arm paired` runs the on and validate arms, one pair at a time in one
backend, and is the receipt the spec quotes. Every reuse setting is set
explicitly in every arm but `default`, which sets none anywhere but on the
way back, where it sets the two only to return to the defaults.
"""

import argparse
from collections import Counter, OrderedDict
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
         "data_head", "footer_range", "data_range", "data_whole",
         # the validator's one-byte conditional GET of a stored metadata
         # object (spec 23 §6); with its whole kind it is the object's reads
         "metadata_validate", "manifest_list_validate", "manifest_validate")
# The metadata kinds, and the kind of each one's probe.
METADATA = ("metadata_whole", "manifest_list", "manifest")
VALIDATE = {"metadata_whole": "metadata_validate", "manifest_list": "manifest_list_validate",
            "manifest": "manifest_validate"}
# Read-path policy is pinned so the request shape does not move with a default.
# A backend's memory of a catalog's configuration (spec 23 §4) is off for the
# workloads and the probes: their shape is "each walk that shares no scope
# asks the catalog for its configuration and its table". `probe_config_memory`
# turns it on and pins what it saves. Kept table answers (spec 23 §4,
# lakehouse.catalog_table_ttl_sec) are off for the same reason: each walk asks the
# catalog for its table. So are checks of stored metadata that stand for later
# ones (spec 23 §6, lakehouse.metadata_validation_ttl_sec).
SETTINGS = {
    "lakehouse.cache_max_bytes_kb": "262144",
    "lakehouse.catalog_config_ttl_sec": "0",
    "lakehouse.catalog_table_ttl_sec": "0",
    "lakehouse.metadata_validation_ttl_sec": "0",
    "lakehouse.read_coalescing": "off",
    "lakehouse.read_window_growth": "off",
    "lakehouse.parallel_small_ranges": "off",
}
# The reuse settings under test (spec 23), by arm: what the session sets for
# its workloads. With the statement scope on (§4) the scans of one statement
# share a walk; with the manifest-length open on (§5) a file open sends no
# HEAD; with validated reuse on (§6) a stored metadata object is asked about
# with one byte before it is served, which cuts bytes and parse time and no
# request. `off`, `on` and `validate` each set all three explicitly;
# `default` sets none and must produce the on arm's shape, because
# `statement`, `on` and `off` are the three defaults (spec 23 §6, §9).
# `paired` measures the on and validate arms alternately in one backend, so
# drift affects both equally. The way back (w13) is the one place that sets
# the two settings of §9 off in the default arm too, only to return to the
# defaults.
ARMS = {
    "off": {"lakehouse.reuse_scope": "off", "lakehouse.skip_file_head": "off",
            "lakehouse.reuse_metadata": "off"},
    "on": {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on",
           "lakehouse.reuse_metadata": "off"},
    "default": {},
    "validate": {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on",
                 "lakehouse.reuse_metadata": "validate"},
}
PAIRED = ("on", "validate")
VALIDATES = "validate"
# The two defaults of spec 23 §9, and where they must come from when a way
# back returns to them: a role's or a database's setting or the configuration
# file would give the values without the arm saying so.
DEFAULTS = {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on"}
SETTINGS_ROWS = ("SELECT name, setting, source FROM pg_settings WHERE name = "
                 "ANY(ARRAY['lakehouse.reuse_scope', 'lakehouse.skip_file_head']) "
                 "ORDER BY name;")
# The premise of the `default` arm alone: it sets none of the three reuse
# settings, so none may come from a role, a database or the configuration
# file. The way back (w13) leaves `lakehouse.reuse_metadata` as its arm set
# it, so it keeps the two of DEFAULTS.
ARM_DEFAULTS = dict(DEFAULTS, **{"lakehouse.reuse_metadata": "auto"})
ARM_SETTINGS_ROWS = ("SELECT name, setting, source FROM pg_settings WHERE name = "
                     "ANY(ARRAY[" + ", ".join(f"'{name}'" for name in sorted(ARM_DEFAULTS)) +
                     "]) ORDER BY name;")
RESET = "SELECT lakehouse.request_stats_reset(); SELECT lakehouse.origin_stats_reset();"
LEDGERS = ("SELECT lakehouse.request_stats()::text; "
           "SELECT head_gets, whole_gets, range_gets, whole_bytes, range_bytes "
           "FROM lakehouse.origin_stats();")
# The ledgers here are the reader's. A plan reads the snapshot's manifest
# metrics by default (module 06d), which would add a load-table request per
# table, and a configuration request when nothing kept one, to every statement and, on a backend's first look, one walk: so every
# backend of this fixture plans on the recorded source, in every arm. The
# `default` arm's premise is about the three reuse settings, which it still
# sets nowhere.
RECORDED_STATS = "SET lakehouse.stats_source = 'recorded';"
# table: (data files at the first version, manifests)
TABLE_SHAPE = {"small": (1, 1), "beta_small": (1, 1), "wide": (12, 2)}
# table: (sum of id at each version)
TABLE_SUMS = {"small": (20100, 45150), "beta_small": (45050,), "wide": (720600,)}
# name: (fixture table, statement, expected value, scans, walks with reuse on,
#        the second table the statement reads, if any).
# A walk is one observation of a table: with reuse off every scan walks, from
# the one catalog answer its statement keeps, and with reuse on the scans of one
# statement share a walk. Every scan here opens the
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


def etag(data):
    """The origin's ETag of an object: derived from its content, so it names
    the bytes and nothing else."""
    return '"' + hashlib.sha256(data).hexdigest()[:24] + '"'


def metadata_kind(path):
    """The metadata kind of an object's path, or None for a data file."""
    if path.endswith(".metadata.json"):
        return "metadata"
    if "/snap-" in path:
        return "manifest_list"
    if "-manifest-" in path:
        return "manifest"
    return None


def set_arm(backend, arm):
    """Set every reuse setting as `arm` means it, explicitly; the default
    arm sets nothing anywhere."""
    backend.must("\n".join(f"SET {name} = '{value}';" for name, value in ARMS[arm].items()))


def reuses(arm):
    """The shape an arm is specified to produce: every arm's but `off`
    shares a walk between the scans of one statement and sends no HEAD on a
    file open. The `default` arm sets nothing and is held to the same shape:
    `statement` and `on` are the defaults (spec 23 §9), and the third
    setting's default changes no shape (§6)."""
    return arm != "off"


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
    """The REST catalog and the object store in one process, on loopback. Its
    object store answers like an S3 provider that is a validator: `Range`,
    `If-None-Match` (the precondition before the range) and `If-Match`."""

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
        # (method, path, Range or None, status, body bytes, If-None-Match or
        # None, If-Match or None)
        self.requests = []
        # the scripted behaviors of the validation probe (spec 23 §6): objects
        # whose every read is refused, and objects a ranged conditional GET of
        # which is answered with the full body
        self.refused = set()
        self.unqualified = set()

    def point(self, table, version):
        """Make the catalog name one version of `table`: another engine's commit."""
        route = next(route for route in self.versions if route.endswith(f"/tables/{table}"))
        self.routes[route] = self.versions[route][version]

    def replace(self, path, data):
        """Replace an object in place, under the name it had."""
        self.objects[path] = data

    def remove(self, path):
        del self.objects[path]

    @contextmanager
    def serve(self):
        origin = self

        class Handler(BaseHTTPRequestHandler):
            def respond(self):
                byte_range = self.headers.get("Range")
                if_none_match = self.headers.get("If-None-Match")
                if_match = self.headers.get("If-Match")
                if origin.latency:
                    time.sleep(origin.latency)
                data, status, headers = b"", 404, []
                tag = None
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
                    tag = etag(data)
                    status = 200
                    if self.path in origin.refused:
                        status = 403
                    elif self.path in origin.unqualified and if_none_match is not None:
                        # the full body to a ranged conditional GET
                        status = 200
                    elif if_match is not None and if_match != tag:
                        status = 412
                    elif if_none_match is not None and if_none_match == tag:
                        status = 304
                    elif byte_range:
                        match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                        start = int(match[1]) if match else len(data)
                        if start >= len(data):
                            status = 416
                        else:
                            end = min(int(match[2]) + 1, len(data)) if match[2] else len(data)
                            headers.append(("Content-Range", f"bytes {start}-{end - 1}/{len(data)}"))
                            data, status = data[start:end], 206
                if tag is not None and status in (200, 206, 304, 403, 412):
                    headers.append(("ETag", tag))
                if status in (304, 403, 412, 416):
                    # as S3 does: a refusal carries no body but an error's
                    data = b""
                sent = len(data) if self.command == "GET" else 0
                origin.requests.append((self.command, self.path, byte_range, status, sent,
                                        if_none_match, if_match))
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
    A metadata read the validator makes is a kind of its own, `<kind>_validate`;
    with its whole kind it is the object's reads. The origin refuses none of
    them unless `failures` says so."""
    counts, sizes = Counter(), Counter()
    refused = 0
    for method, path, byte_range, status, size, if_none_match, if_match in requests:
        if status not in (200, 206, 304):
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
        if if_none_match is not None:
            # the validator's probe of a stored metadata object (spec 23 §6)
            kind = VALIDATE.get(kind)
            assert kind is not None, ("a data file is never asked about", method, path)
            assert byte_range == "bytes=0-0", ("the probe asks for one byte", method, path)
        counts[kind] += 1
        sizes[kind] += size
    return ({kind: counts[kind] for kind in KINDS}, {kind: sizes[kind] for kind in KINDS})


def reads(requests, kind):
    """The reads of a metadata kind, however made: whole, or validated. A
    kind that is never validated is its own count."""
    return requests[kind] + (requests[VALIDATE[kind]] if kind in VALIDATE else 0)


class Store:
    """What the validator's store holds, as the drill's statements leave it.
    In validate mode every metadata read follows one rule (spec 23 §6): an
    object the store holds is asked about first with one byte, an object it
    does not hold is fetched whole and then held, and an object the provider
    showed unqualified is fetched whole and never filled. The rule is checked
    against the wire record of each validate-arm statement, which the model
    then learns from. It starts empty: nothing before the first statement of
    an arm is measured. The cap is modeled too (`byte_cap`): the store holds
    payload bytes up to `lakehouse.reuse_max_bytes`, an object larger than
    the cap is never kept, and past the cap the entry used longest ago goes."""

    def __init__(self, objects):
        # Track admitted sizes in recency order. The origin may have
        # overwritten or removed an object before the next probe.
        self.objects, self.held, self.unqualified = objects, OrderedDict(), set()
        self.cap = None

    def byte_cap(self, cap):
        """`lakehouse.reuse_max_bytes` set to `cap` bytes (None: unbounded):
        the entry used longest ago goes until what is held fits the cap."""
        self.cap = cap
        self.evict()

    def evict(self):
        if self.cap is None:
            return
        while self.held and sum(self.held.values()) > self.cap:
            self.held.popitem(last=False)

    def admit(self, path, size):
        # A refusal cannot evict other objects to make room.
        if not size or (self.cap is not None and size > self.cap) or path in self.unqualified:
            return
        self.held[path] = size
        self.evict()

    def check(self, requests):
        pinned = {}  # path -> the validator a 206 named: its next read carries If-Match
        for method, path, byte_range, status, size, if_none_match, if_match in requests:
            kind = metadata_kind(path)
            if kind is None:
                assert if_none_match is None and if_match is None, \
                    ("a data file is never asked about", method, path)
                continue
            assert method == "GET", (method, path)
            if path in pinned:
                assert (byte_range, status, if_none_match, if_match) == \
                    (None, 200, None, pinned.pop(path)), \
                    ("the read behind a 206 is bound to the generation its probe named", path)
                self.admit(path, size)
                continue
            if if_none_match is not None:
                assert path in self.held, ("an object the store does not hold is not probed", path)
                assert byte_range == "bytes=0-0" and if_match is None, ("the probe's shape", path)
                assert status in (304, 206, 403, 404, 200), (path, status)
                self.held.move_to_end(path)
                if status == 206:
                    # Retire before refetch. The replacement may be too large.
                    assert if_none_match != etag(self.objects[path]), (path, "unchanged, yet 206")
                    del self.held[path]
                    pinned[path] = etag(self.objects[path])
                else:
                    if status == 404:
                        assert path not in self.objects, (path, "404 for an object that is there")
                    else:
                        assert if_none_match == etag(self.objects[path]), (path, status)
                    if status != 304:
                        # refused, gone, or answered with a full body: the entry is dropped
                        del self.held[path]
                        if status == 200:
                            self.unqualified.add(path)
                continue
            # a plain read: never of a held object, which is asked about first
            assert path not in self.held, ("a stored object is fetched whole without its probe", path)
            assert (byte_range, status, if_match) == (None, 200, None), (path, byte_range, status)
            self.admit(path, size)
        assert not pinned, ("a 206's read behind If-Match never came", pinned)


class Backend:
    """One psql process, so one PostgreSQL backend, for every statement."""

    END = "@@reader-reuse-end@@"

    def __init__(self, db):
        self.psql = subprocess.Popen(
            PSQL[:2] + ["-d", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, bufsize=1,
            env=dict(os.environ, PGAPPNAME="reader_reuse_smoke", PGCONNECT_TIMEOUT="5"))
        self.must(RECORDED_STATS)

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


def measure(backend, origin, objects, statement, scopes=0, failures=0, store=None):
    """Run one statement in the backend and reconcile wire and ledgers.
    `scopes` is how many reader scopes may be live once it has completed,
    `failures` how many requests the origin may refuse, `store` the model of
    the validator's store when the statement runs in validate mode: the
    store's rule is checked on every metadata read of the statement."""
    mark = len(origin.requests)
    backend.must(RESET)
    started = time.perf_counter()
    output = backend.run(statement)
    wall = time.perf_counter() - started
    ledger, origin_counts = backend.must(LEDGERS).splitlines()
    head, whole, ranges, whole_bytes, range_bytes = map(int, origin_counts.split("|"))
    served = origin.requests[mark:]
    requests, sizes = classify(served, objects, failures)
    if store is not None:
        store.check(served)
    stats = json.loads(ledger)
    assert stats["read_scopes"] == scopes, (stats, "live reader scopes after the statement")
    probes = [request for request in served if request[5] is not None]
    return {
        "statement": statement,
        "output": output,
        "scopes": scopes,
        "wall_s": wall,
        "requests": requests,
        "bytes": sizes,
        "probes": {"sent": len(probes),
                   # the answers under which a probe counts as a ranged read
                   "ranged": sum(request[3] in (304, 206) for request in probes)},
        "product": {
            "request_stats": stats,
            "head_gets": head, "whole_gets": whole, "range_gets": ranges,
            "whole_bytes": whole_bytes, "range_bytes": range_bytes,
        },
    }


def check_ledgers(sample):
    """The product ledgers equal the wire record, by kind. A metadata object
    read whole is a whole GET; a probe is one `validate_get`, and counts as a
    ranged read of its body's length when answered 304 or 206; each probe
    came to exactly one outcome."""
    requests = sample["requests"]
    stats = sample["product"]["request_stats"]
    assert stats["catalog_config_gets"] == requests["catalog_config"], (stats, requests)
    assert stats["catalog_load_table_gets"] == requests["catalog_load_table"], (stats, requests)
    assert stats["catalog_list_gets"] == 0, stats
    assert stats["read_scopes"] == sample["scopes"], (stats, "a scope outlived its statement")
    product = sample["product"]
    assert product["whole_gets"] == sum(requests[kind] for kind in METADATA), product
    assert product["head_gets"] == requests["data_head"], product
    assert product["range_gets"] == (requests["footer_range"] + requests["data_range"]
                                     + sample["probes"]["ranged"]), product
    probes = sum(requests[kind] for kind in VALIDATE.values())
    assert stats["validate_gets"] == probes == sample["probes"]["sent"], (stats, requests)
    assert (stats["validated_reuses"] + stats["invalidated_discards"] + stats["auth_failures"]
            == probes), stats


def check(sample, scans, walks, manifests, files, skip_head, answers=None):
    """The request shape of one statement: `scans` of tables with `manifests`
    manifests that open `files` data files per scan, making `walks`
    independent observations from `answers` catalog answers, by default one
    each. Each scan sends a HEAD per file it opens,
    unless it trusts the manifest's lengths (spec 23 §5): then none. Each
    metadata object is read once per walk: whole, or with validated reuse on
    (spec 23 §6) by a one-byte probe; the two together are its reads."""
    requests = sample["requests"]
    expected = {
        "catalog_config": answers or walks, "catalog_load_table": answers or walks,
        "metadata_whole": walks,
        "manifest_list": walks, "manifest": walks * manifests,
        "data_head": 0 if skip_head else scans * files,
        "footer_range": 2 * walks * files, "data_range": walks * files, "data_whole": 0,
    }
    for kind, count in expected.items():
        # in the off and on arms no probe is made, and the two counts are one
        assert reads(requests, kind) == count, (kind, requests, expected)
    check_ledgers(sample)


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
        "probes": runs[0]["probes"],
        "product": runs[0]["product"],
        "wall_s": [sample["wall_s"] for sample in runs],
    }


def measure_in(backend, origin, objects, store, statement, arm, **expectations):
    """`measure` under `arm`'s settings; in a validating arm the store's rule
    is checked on the statement's reads."""
    return measure(backend, origin, objects, statement,
                   store=store if arm == VALIDATES else None, **expectations)


def warm(backend, origin, objects, store, statement, arm):
    """Run `statement` once, unrecorded, before a validating arm's samples.
    The first statement through a cold store is the on arm's walk, whole
    fetches that fill the store; from then on every sample shows the
    validated shape. Other arms have no store to warm."""
    if arm != VALIDATES:
        return None
    set_arm(backend, arm)
    first = measure_in(backend, origin, objects, store, statement, arm)
    check_ledgers(first)
    return first


def check_arm_premise(backend):
    """The `default` arm's premise, checked before anything runs: all three
    reuse settings at their default, and the default is where they got it
    (`pg_settings`' `source`). The arm's shape cannot tell a probe from a
    whole fetch, so this is the only place a role's, a database's or the
    configuration file's `lakehouse.reuse_metadata` is caught. Returns what
    `pg_settings` showed."""
    rows = backend.must(ARM_SETTINGS_ROWS).splitlines()
    seen = dict((name, (setting, source)) for name, setting, source in
                (row.split("|") for row in rows))
    assert seen == {name: (value, "default") for name, value in ARM_DEFAULTS.items()}, (
        "the reuse settings are not at their defaults from the default source", seen)
    return rows


def check_read_window_default(backend):
    """The GUC starts at the shared reader default and returns to it."""
    assert backend.must("SHOW lakehouse.read_window_growth") == "budgeted"
    assert backend.must("SELECT setting || '|' || source FROM pg_settings "
                        "WHERE name = 'lakehouse.read_window_growth'") == "budgeted|default"
    values = backend.must("""
        SET lakehouse.read_window_growth = off;
        SET lakehouse.read_window_growth TO DEFAULT;
        SHOW lakehouse.read_window_growth;
        BEGIN;
        SET lakehouse.read_window_growth = bulk;
        SHOW lakehouse.read_window_growth;
        ROLLBACK;
        SHOW lakehouse.read_window_growth;
        SET lakehouse.read_window_growth = auto;
        RESET lakehouse.read_window_growth;
        SHOW lakehouse.read_window_growth;
    """)
    assert values.splitlines() == ["budgeted", "bulk", "budgeted", "budgeted"], values


def check_defaults(backend):
    """The two settings of spec 23 §9 are at their default, and the default is
    where they got it (`pg_settings`' `source`): the premise of every way
    back to the defaults, in whichever arm it runs. Returns what `pg_settings`
    showed."""
    rows = backend.must(SETTINGS_ROWS).splitlines()
    seen = dict((name, (setting, source)) for name, setting, source in
                (row.split("|") for row in rows))
    assert seen == {name: (value, "default") for name, value in DEFAULTS.items()}, (
        "the reuse settings are not at their defaults from the default source", seen)
    return rows


def run_workload(backend, origin, objects, store, name, relation, function, arm, samples):
    """Run one workload `samples` times; every run must return the expected
    value and have the request shape its arm is specified to produce."""
    table, template, value, scans, shared_walks, other = WORKLOADS[name]
    statement = template.format(t=relation, fn=function,
                                u=relation.replace("_small", "_beta_small"))
    set_arm(backend, arm)
    first = warm(backend, origin, objects, store, statement, arm)
    runs = [measure_in(backend, origin, objects, store, statement, arm) for _ in range(samples)]
    files, manifests = TABLE_SHAPE[table]
    walks = shared_walks if reuses(arm) else scans
    for sample in runs:
        assert sample["output"] == str(value), (name, sample["output"], value)
        check(sample, scans=scans, walks=walks, manifests=manifests, files=files,
              skip_head=reuses(arm), answers=shared_walks)
    if arm == VALIDATES:
        # the validated shape: every metadata read a probe, none a whole fetch
        for sample in runs:
            assert sum(sample["requests"][kind] for kind in VALIDATE.values()) == \
                walks * (2 + manifests), sample["requests"]
            assert sum(sample["requests"][kind] for kind in METADATA) == 0, sample["requests"]
    else:
        # no stored object is asked about: every metadata read is a whole fetch
        for sample in runs:
            assert sum(sample["requests"][kind] for kind in VALIDATE.values()) == 0, (
                arm, sample["requests"])
    found = report(name, relation, runs)
    found["first_statement"] = first["requests"] if first else None
    return found


def run_paired(backend, origin, objects, store, name, relation, function, pairs):
    """`pairs` samples of each paired arm, taken alternately in one backend."""
    table, template, value, scans, shared_walks, other = WORKLOADS[name]
    statement = template.format(t=relation, fn=function,
                                u=relation.replace("_small", "_beta_small"))
    files, manifests = TABLE_SHAPE[table]
    runs = {arm: [] for arm in PAIRED}
    firsts = {arm: warm(backend, origin, objects, store, statement, arm) for arm in PAIRED}
    for pair in range(pairs):
        # which arm goes first alternates too
        order = PAIRED if pair % 2 == 0 else PAIRED[::-1]
        for arm in order:
            # each setting under test: this arm's value, set explicitly
            set_arm(backend, arm)
            sample = measure_in(backend, origin, objects, store, statement, arm)
            assert sample["output"] == str(value), (name, arm, sample["output"], value)
            check(sample, scans=scans, walks=shared_walks if reuses(arm) else scans,
                  manifests=manifests, files=files, skip_head=reuses(arm), answers=shared_walks)
            if arm != VALIDATES:
                assert sum(sample["requests"][kind] for kind in VALIDATE.values()) == 0, (
                    arm, sample["requests"])
            runs[arm].append(sample)
    found = {arm: report(f"{name}/{arm}", relation, samples) for arm, samples in runs.items()}
    for arm in PAIRED:
        found[arm]["first_statement"] = firsts[arm]["requests"] if firsts[arm] else None
    return found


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


def run_count_star(backend, origin, objects, store, relation, face, value, manifests, files,
                   arm, pin=None):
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
    sample = measure_in(backend, origin, objects, store, statement, arm)
    key = f"{relation} ({face}{'' if pin is None else f', pin {pin}'})"
    requests = sample["requests"]
    assert sample["output"] == str(value), (key, sample["output"], value, requests)
    expected = {"catalog_config": 1, "catalog_load_table": 1, "metadata_whole": 1,
                "manifest_list": 1, "manifest": manifests, "data_whole": 0}
    if face == "fdw":
        expected.update(data_head=0, footer_range=0, data_range=0)
    else:
        # a HEAD each unless the manifest-length open is on (spec 23 §5)
        expected.update(data_head=0 if reuses(arm) else files, footer_range=2 * files)
    for kind, count in expected.items():
        # each metadata object is read once, whole or by a probe (spec 23 §6)
        assert reads(requests, kind) == count, (key, kind, requests, expected)
    assert requests["data_range"] >= (0 if face == "fdw" else 1), (key, requests)
    check_ledgers(sample)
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


def run_count_stars(backend, origin, objects, tag, arm, store):
    """count(*) on both faces at the head of every table, then at snapshot 1
    of the two-snapshot table: a count must agree with a scan of the same
    table, whatever face it is read through."""
    counts = {}
    for name, (head, snapshot, files, manifests) in COUNT_TABLES.items():
        for face in ("fdw", "managed"):
            relation = f"{tag}_{face}_{name}"
            samples = counts.setdefault(name, {})
            samples[face] = run_count_star(backend, origin, objects, store, relation, face, head,
                                           manifests, files, arm)
            if snapshot is not None:
                samples[f"{face}@1"] = run_count_star(backend, origin, objects, store, relation,
                                                      face, snapshot, 1, 1, arm, pin=1)
    return counts


def scans_outside_executor(backend, origin, objects, relations, unanalyzed, scopes, arm, store):
    """ANALYZE and a planner estimate open their scans outside the executor.
    They walk the catalog even with a cursor open, and walk no less for it:
    between a cursor's fetches its scope is not running, and nothing that is
    not the cursor's statement may use it. Both run with the probe arm's
    settings, so a file open sends no HEAD when it skips them (spec 23 §5).
    That holds for ANALYZE of either face, the table the cursor reads
    included. ANALYZE of a foreign table asks the catalog twice (the
    planner's size estimate and the sample), of a managed table once (the
    sample). The planner asks the catalog only for a table without local
    statistics, so its check, `unanalyzed`, reads a table ANALYZE has not
    touched. `scopes` is how many scopes are live."""
    analyzed = {}
    for relation, walks in relations.items():
        sample = measure_in(backend, origin, objects, store, f"ANALYZE {relation}", arm,
                            scopes=scopes)
        assert "ERROR" not in sample["output"], sample["output"]
        for kind in ("catalog_config", "catalog_load_table", "metadata_whole"):
            assert reads(sample["requests"], kind) == walks, (relation, kind, sample["requests"])
        analyzed[relation] = sample["requests"]
    planned = None
    if unanalyzed:
        planned = measure_in(backend, origin, objects, store,
                             "SET lakehouse.plan_rows_mode = 'metadata'; "
                             f"EXPLAIN SELECT * FROM {unanalyzed}; RESET lakehouse.plan_rows_mode;",
                             arm, scopes=scopes)
        assert planned["requests"]["catalog_config"] == 1, planned["requests"]
        assert planned["requests"]["catalog_load_table"] == 1, planned["requests"]
    return {"analyze": analyzed, "plan": planned["requests"] if planned else None}


def probe_next_statement(backend, origin, objects, relation, arm, samples, store, first):
    """A scope ends with its statement. Another engine commits between two
    statements; the second one must observe the commit, under either arm.
    With validated reuse on, the first statement after the commit (`first`:
    the two faces read one table, and the first face meets the commit for
    both) finds a new metadata.json, manifest list and manifest, fetched
    whole, and asks about the one manifest the commit carried forward: the
    refetch after a blind commit, and the catalog walk unchanged. The other
    face's statement asks about all four."""
    statement = f"SELECT sum(id) FROM {relation}"
    origin.point("small", 0)
    before = measure_in(backend, origin, objects, store, statement, arm)
    origin.point("small", 1)
    if arm == VALIDATES:
        # unrecorded: the walk that meets the commit
        refetch = measure_in(backend, origin, objects, store, statement, arm)
        assert refetch["output"] == "45150", refetch["output"]
        check(refetch, scans=1, walks=1, manifests=2, files=2, skip_head=reuses(arm))
        # fetched whole, then asked about: metadata, list, manifests
        whole, probed = ((1, 1, 1), (0, 0, 1)) if first else ((0, 0, 0), (1, 1, 2))
        assert (refetch["requests"]["metadata_whole"], refetch["requests"]["manifest_list"],
                refetch["requests"]["manifest"]) == whole, refetch["requests"]
        assert (refetch["requests"]["metadata_validate"],
                refetch["requests"]["manifest_list_validate"],
                refetch["requests"]["manifest_validate"]) == probed, refetch["requests"]
    runs = [measure_in(backend, origin, objects, store, statement, arm) for _ in range(samples)]
    origin.point("small", 0)
    assert before["output"] == "20100", before["output"]
    check(before, scans=1, walks=1, manifests=1, files=1, skip_head=reuses(arm))
    for sample in runs:
        assert sample["output"] == "45150", "a statement observed an earlier statement's table"
        # the commit carried the first manifest forward and added one file
        check(sample, scans=1, walks=1, manifests=2, files=2, skip_head=reuses(arm))
    return {"before_commit": before["output"], "after_commit": report(
        "w6_statement_after_a_blind_commit", relation, runs)}


def probe_cursor(backend, origin, objects, relation, tag, arm, store, unanalyzed=()):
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
    failed = measure_in(backend, origin, objects, store,
                        f"BEGIN; SAVEPOINT {tag}_s; SELECT {tag}_{face}_broken(); "
                        f"ROLLBACK TO SAVEPOINT {tag}_s;", arm)
    assert "raised after a scan" in failed["output"], failed["output"]
    outside_after_failure = scans_outside_executor(backend, origin, objects, analyzed,
                                                   next(iter(unanalyzed), None), 0, arm, store)
    # The probes run with the probe arm's settings, so a file open sends no
    # HEAD when it skips them (spec 23 §5). ANALYZE opened each table's file
    # once, itself: two footer ranges that reached the origin.
    for table, requests in outside_after_failure["analyze"].items():
        assert requests["data_head"] == 0 and requests["footer_range"] == 2, (
            "ANALYZE did not open the file itself", table, requests)
    backend.must("COMMIT;")

    opened = 0 if face == "managed" else 1
    declared = measure_in(backend, origin, objects, store,
                          f"BEGIN; DECLARE {tag}_cur CURSOR FOR SELECT sum(id) FROM {relation}",
                          arm, scopes=1)
    check(declared, scans=opened, walks=opened, manifests=1, files=0, skip_head=reuses(arm))
    # A DO block is not an executor statement: it has no scope of its own,
    # so from it the count is the cursors the transaction holds open.
    from_do = measure_in(backend, origin, objects, store,
                         "DO $$ BEGIN RAISE NOTICE 'live=%', "
                         "lakehouse.request_stats()->>'read_scopes'; END $$;", arm, scopes=1)
    assert "live=1" in from_do["output"], from_do["output"]
    first = None
    nested = None
    if face == "managed":
        # The cursor's first fetch opens its scan: the statement is running
        # again, and the open is its own. Also when a later statement does the
        # fetching: that statement's scan and the cursor's are two.
        # (in the transaction already open: the first cursor is declared)
        nested = measure_in(backend, origin, objects, store,
                            f"DECLARE {tag}_n CURSOR FOR SELECT sum(id) FROM {relation}; "
                            f"SELECT (SELECT sum(id) FROM {relation}) + {tag}_fetch('{tag}_n'); "
                            f"CLOSE {tag}_n;", arm, scopes=1)
        assert nested["output"] == "20101", nested["output"]
        for kind in ("catalog_config", "catalog_load_table", "metadata_whole"):
            assert reads(nested["requests"], kind) == 2, (kind, nested["requests"])
        first = measure_in(backend, origin, objects, store, f"FETCH 1 IN {tag}_cur;", arm,
                           scopes=1)
        check(first, scans=1, walks=1, manifests=1, files=1, skip_head=reuses(arm))
        assert first["output"] == "20100", first["output"]
    origin.point("small", 1)
    # The cursor's scope stays, and only the cursor's statement uses it:
    # another engine has committed, and ANALYZE reads what it finds itself.
    outside_while_open = scans_outside_executor(backend, origin, objects, analyzed,
                                                next(iter(unanalyzed[1:]), None), 1, arm, store)
    # ANALYZE opened each table's file twice, itself: two opens are four
    # footer ranges that reached the origin, and no HEAD, the probes running
    # with the settings that skip it (spec 23 §5). The managed cursor's fetch
    # cached those very ranges under its own handle; a scan that joined it
    # would have sent none.
    for table, requests in outside_while_open["analyze"].items():
        assert requests["data_head"] == 0 and requests["footer_range"] == 4, (
            "ANALYZE read the cursor's old snapshot", table, requests)
    fetched = measure_in(backend, origin, objects, store,
                         f"FETCH 1 IN {tag}_cur; CLOSE {tag}_cur; COMMIT;", arm)
    after = measure_in(backend, origin, objects, store, f"SELECT sum(id) FROM {relation}", arm)
    origin.point("small", 0)
    expected = "" if face == "managed" else "20100"
    assert fetched["output"] == expected, ("the cursor left the snapshot it opened with",
                                           fetched["output"])
    assert fetched["requests"]["catalog_config"] == 0, fetched["requests"]
    assert after["output"] == "45150", ("a statement reused the closed cursor's scope",
                                        after["output"])
    check(after, scans=1, walks=1, manifests=2, files=2, skip_head=reuses(arm))
    return {"failed_statement": failed["output"].strip(),
            "scopes_seen_from_a_do_block": "live=1",
            "scans_outside_executor_after_failure": outside_after_failure,
            "declared": declared["requests"],
            "fetched_from_inside_a_later_statement": nested["requests"] if nested else None,
            "first_fetch": first["requests"] if first else None,
            "scans_outside_executor_while_open": outside_while_open,
            "fetched": fetched["output"], "fetched_requests": fetched["requests"],
            "after": after["output"]}


def probe_many_cursors(backend, origin, objects, relation, tag, arm, store, count=70):
    """However many cursors a transaction holds open, each keeps its scope
    until it is closed, a statement in between ends exactly its own, and
    closing one cursor ends that cursor's scope and no other's."""
    origin.point("small", 0)
    declares = " ".join(f"DECLARE {tag}_c{i} CURSOR FOR SELECT sum(id) FROM {relation};"
                        for i in range(count))
    opened = measure_in(backend, origin, objects, store, f"BEGIN; {declares}", arm, scopes=count)
    assert opened["requests"]["catalog_config"] == count, opened["requests"]
    between = [measure_in(backend, origin, objects, store, f"SELECT sum(id) FROM {relation}", arm,
                          scopes=count) for _ in range(3)]
    one_closed = measure_in(backend, origin, objects, store, f"CLOSE {tag}_c0;", arm,
                            scopes=count - 1)
    rest = " ".join(f"CLOSE {tag}_c{i};" for i in range(1, count))
    closed = measure_in(backend, origin, objects, store, f"{rest} COMMIT;", arm)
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


def probe_config_memory(backend, origin, objects, relation, other, elsewhere, arm):
    """The backend's memory of a catalog's configuration (spec 23 §4), with
    the statement scope off so that nothing else shares. The first statement
    of a backend asks the catalog for its configuration and its table; the
    statement after it asks for the table only, and two tables of one
    warehouse in one statement are two loads. A table of another warehouse
    asks for that warehouse's configuration, once. With the memory off every
    walk asks again: one configuration per walk. The ledgers equal the wire
    record throughout."""
    def shape(sample):
        check_ledgers(sample)
        return (sample["requests"]["catalog_config"], sample["requests"]["catalog_load_table"])

    backend.must("SET lakehouse.catalog_config_ttl_sec = 600; SET lakehouse.reuse_scope = off;")
    try:
        one = f"SELECT count(*) FROM {relation}"
        two = one + f" UNION ALL SELECT count(*) FROM {other}"
        first = measure(backend, origin, objects, one)
        second = measure(backend, origin, objects, one)
        pair = measure(backend, origin, objects, two)
        away = f"SELECT count(*) FROM {elsewhere}"
        other_warehouse = measure(backend, origin, objects, away)
        other_again = measure(backend, origin, objects, away)
        assert shape(first) == (1, 1), first["requests"]
        assert shape(second) == (0, 1), second["requests"]
        assert shape(pair) == (0, 2), pair["requests"]
        assert shape(other_warehouse) == (1, 1), other_warehouse["requests"]
        assert shape(other_again) == (0, 1), other_again["requests"]
        seconds = ("SELECT setting || '|' || unit FROM pg_settings "
                   "WHERE name = 'lakehouse.catalog_config_ttl_sec'")
        assert backend.must(seconds) == "600|s"
        assert backend.must("SELECT count(*) FROM pg_settings "
                            "WHERE name = 'lakehouse.catalog_config_ttl'") == "0"
        backend.must("BEGIN; SET LOCAL lakehouse.catalog_config_ttl_sec = 0;")
        assert shape(measure(backend, origin, objects, one)) == (1, 1)
        assert shape(measure(backend, origin, objects, one)) == (1, 1)
        backend.must("ROLLBACK;")
        assert backend.must(seconds) == "600|s"
        assert shape(measure(backend, origin, objects, one)) == (1, 1)
        assert shape(measure(backend, origin, objects, one)) == (0, 1)
        backend.must("BEGIN; SET LOCAL lakehouse.catalog_config_ttl_sec = 15;")
        assert backend.must(seconds) == "15|s"
        assert shape(measure(backend, origin, objects, one)) == (1, 1)
        assert shape(measure(backend, origin, objects, one)) == (0, 1)
        backend.must("ROLLBACK;")
        backend.must("SET lakehouse.catalog_config_ttl_sec = 0;")
        single = measure(backend, origin, objects, one)
        pair_off = measure(backend, origin, objects, two)
        assert shape(single) == (1, 1), single["requests"]
        assert shape(pair_off) == (2, 2), pair_off["requests"]
    finally:
        # the fixture's own settings again: the memory off, and the scope as
        # the arm means it (the default arm sets none, from the default)
        backend.must("SET lakehouse.catalog_config_ttl_sec = 0; RESET lakehouse.reuse_scope;")
        set_arm(backend, arm)
    return {"first_statement": shape(first), "second_statement": shape(second),
            "two_tables": shape(pair), "another_warehouse": shape(other_warehouse),
            "another_warehouse_again": shape(other_again), "memory_off_one_table": shape(single),
            "memory_off_two_tables": shape(pair_off)}


def probe_byte_cap(backend, origin, objects, relation, tag, store):
    """`lakehouse.reuse_max_bytes` reaches the store (spec 23 §6): in validate
    mode, the store warm, one statement each, the table's three objects read
    in the order metadata.json, manifest list, manifest. With the cap at 0
    the next statement fetches every object whole and sends no probe: the
    cap emptied the store, and keeps nothing. RESET fills the store again,
    whole, and the statement after that probes. The same setting inside a
    transaction reaches the store at once, and its ROLLBACK restores the
    cap: the store stays as the setting left it until a statement fills it
    again. A cap that fits the manifest list and the manifest but not all
    three objects holds only those two. Under it every statement is three
    whole fetches: a fetch of the object that does not fit evicts the entry
    used longest ago, so nothing a statement reads is still held when the
    next statement reads it. With the cap raised again, the two that fit are
    asked about and metadata.json is fetched; the statement after that asks
    about all three. Every read is checked against the model of the store,
    which applies the same cap."""
    prefix = f"/warehouse/{tag}/small"
    listing, manifest = f"{prefix}/snap-1.avro", f"{prefix}/s1-manifest-1.avro"
    statement = f"SELECT sum(id) FROM {relation}"

    def run(whole, asked, cap=None, discarded=0):
        """One statement, with the cap set to `cap` bytes first when it is
        not None: `whole` and `asked` are the metadata.json, manifest-list
        and manifest fetches and probes it must make, and the counters the
        ledger must show."""
        if cap is not None:
            backend.must(f"SET lakehouse.reuse_max_bytes = {cap};")
            store.byte_cap(cap)
        sample = measure_in(backend, origin, objects, store, statement, VALIDATES)
        assert sample["output"] == "20100", sample["output"]
        check_ledgers(sample)
        requests = sample["requests"]
        assert (requests["metadata_whole"], requests["manifest_list"],
                requests["manifest"]) == whole, ("fetched whole", cap, requests)
        assert (requests["metadata_validate"], requests["manifest_list_validate"],
                requests["manifest_validate"]) == asked, ("asked about", cap, requests)
        stats, probes = sample["product"]["request_stats"], sum(asked)
        assert (stats["validate_gets"], stats["validated_reuses"], stats["invalidated_discards"],
                stats["auth_failures"]) == (probes, probes - discarded, discarded, 0), (cap, stats)
        assert sample["product"]["whole_gets"] == sum(whole), (cap, sample["product"])
        return requests

    def reset():
        backend.must("RESET lakehouse.reuse_max_bytes;")
        store.byte_cap(None)

    fetched, nothing, asked = (1, 1, 1), (0, 0, 0), (1, 1, 1)
    found = {"warm": run(nothing, asked)}
    # the cap empties the store and keeps nothing: whole fetches, no probe
    found["cap_zero"] = run(fetched, nothing, cap=0)
    # RESET: the store fills again, whole; the statement after that asks
    reset()
    found["after_reset"] = run(fetched, nothing)
    found["warm_again"] = run(nothing, asked)
    # a setting inside a transaction reaches the store at once and leaves
    # with the transaction: the rollback restores the cap, the store stays
    # as the setting left it until a statement fills it again
    backend.must("BEGIN; SET lakehouse.reuse_max_bytes = 0;")
    store.byte_cap(0)
    found["cap_zero_in_transaction"] = run(fetched, nothing)
    backend.must("ROLLBACK;")
    store.byte_cap(None)
    found["after_rollback"] = run(fetched, nothing)
    found["warm_after_rollback"] = run(nothing, asked)
    # a cap below the working set holds only what fits: the list and the manifest
    two_fit = len(objects[listing]) + len(objects[manifest])
    assert two_fit < sum(len(objects[path]) for path in
                         (f"{prefix}/00001-1.metadata.json", listing, manifest))
    found["cap_two_fit"] = run(fetched, nothing, cap=two_fit)
    # raised again: the two that fit are asked about, metadata.json is fetched
    reset()
    found["after_raise"] = run((1, 0, 0), (0, 1, 1))
    found["warm_after_raise"] = run(nothing, asked)

    # Grow only the JSON object, with legal trailing whitespace. Once the
    # provider reports a replacement, the old object cannot be probed
    # again, even when the replacement exceeds the entire budget.
    metadata = f"{prefix}/00001-1.metadata.json"
    original = objects[metadata]
    cap = two_fit + len(original)
    found["exact_fit"] = run(nothing, asked, cap=cap)
    origin.replace(metadata, original + b" " * (two_fit + 1))
    try:
        found["oversized_replacement"] = run((1, 0, 0), asked, discarded=1)
        found["oversized_again"] = run((1, 0, 0), (0, 1, 1))
    finally:
        origin.replace(metadata, original)
        reset()
    found["restored_metadata"] = run((1, 0, 0), (0, 1, 1))
    found["restored_warm"] = run(nothing, asked)
    return found


def probe_cache_off(backend, origin, objects, relation, store):
    """The store is independent of the block cache budget (spec 23 §6).
    With the statement scope on, a statement's three scans of one table
    share one observation and one handle. With the cache on the first scan's
    validated reads are kept under that handle, and the scans after it plan
    from them without a request: three probes, one per object. With the
    cache off nothing is kept under the handle, so the second and the third
    scan ask about the manifest list and the manifest again, each answered
    304: seven probes. Every read still reaches the provider, and the rows
    and the catalog walk are the statement's either way."""
    statement = ("SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id "
                 "JOIN {t} c ON b.id = c.id").format(t=relation)

    def run(cache, probes):
        kb = SETTINGS["lakehouse.cache_max_bytes_kb"] if cache == "on" else "0"
        backend.must(f"SET lakehouse.cache_max_bytes_kb = {kb};")
        sample = measure_in(backend, origin, objects, store, statement, VALIDATES)
        assert sample["output"] == "200", sample["output"]
        check_ledgers(sample)
        requests = sample["requests"]
        asked = {kind: requests[VALIDATE[kind]] for kind in METADATA}
        assert asked == probes, (cache, asked, probes)
        assert sum(requests[kind] for kind in METADATA) == 0, (cache, "nothing fetched whole")
        stats = sample["product"]["request_stats"]
        assert (stats["catalog_config_gets"], stats["catalog_load_table_gets"]) == (1, 1), stats
        assert (stats["validate_gets"], stats["validated_reuses"], stats["invalidated_discards"],
                stats["auth_failures"]) == (sum(probes.values()), sum(probes.values()), 0, 0), stats
        print(json.dumps({"case": "store-cache-off", "cache": cache, "requests": requests}),
              flush=True)
        return requests

    three = {"metadata_whole": 1, "manifest_list": 1, "manifest": 1}
    found = {"cache_on": run("on", three)}
    found["cache_off"] = run("off", {"metadata_whole": 1, "manifest_list": 3, "manifest": 3})
    found["cache_on_again"] = run("on", three)
    return found


def probe_validation(backend, origin, objects, relation, tag, store):
    """The validator's contract on one table's manifest list (spec 23 §6; the
    denial tests of spec 21 §6.3), one statement each, all in validate mode.
    The catalog is walked by every statement alike. In order: the object
    replaced in place under its name is asked about (206), read again behind
    `If-Match`, and the statement sees the new content; the provider's
    refusal of a stored object's probe fails the statement and drops the
    entry, and the next statement fetches it again; an object the provider
    no longer has is not found and dropped; a full body to the ranged probe
    makes the object unqualified: a plain fetch follows, and the object is
    never asked about again."""
    listing = f"/warehouse/{tag}/small/snap-1.avro"
    original = origin.objects[listing]
    statement = f"SELECT sum(id) FROM {relation}"
    found = {}
    metadata_kinds = ("metadata_whole", "metadata_validate", "manifest_list",
                      "manifest_list_validate", "manifest", "manifest_validate")

    def run(exact=None, error=None, failures=0, **counters):
        """One statement: `exact` is its whole output (a value, or "" for
        NULL), `error` a text its ERROR line carries."""
        sample = measure_in(backend, origin, objects, store, statement, VALIDATES,
                            failures=failures)
        if error is None:
            assert sample["output"] == exact, (sample["output"], exact)
        else:
            assert "ERROR" in sample["output"] and error in sample["output"], sample["output"]
        assert (sample["requests"]["catalog_config"], sample["requests"]["catalog_load_table"]) == \
            (1, 1), "the catalog is walked alike"
        check_ledgers(sample)
        stats = sample["product"]["request_stats"]
        for counter, value in counters.items():
            assert stats[counter] == value, (counter, stats, counters)
        return {kind: sample["requests"][kind] for kind in metadata_kinds}

    # warm: each of the three objects asked about, each answered 304
    found["warm"] = run(exact="20100", validate_gets=3, validated_reuses=3,
                        invalidated_discards=0, auth_failures=0)
    assert found["warm"] == {"metadata_whole": 0, "metadata_validate": 1, "manifest_list": 0,
                             "manifest_list_validate": 1, "manifest": 0, "manifest_validate": 1}
    # replaced in place: an empty manifest list, so the table has no rows
    empty = Path(tempfile.mkdtemp(prefix="reader-reuse-empty-")) / "snap-1.avro"
    write_avro(empty, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null",
        "sequence-number": "1", "format-version": "2",
    }, [])
    origin.replace(listing, empty.read_bytes())
    found["replaced"] = run(exact="", validate_gets=2, validated_reuses=1, invalidated_discards=1)
    assert found["replaced"] == {"metadata_whole": 0, "metadata_validate": 1, "manifest_list": 1,
                                 "manifest_list_validate": 1, "manifest": 0, "manifest_validate": 0}
    origin.replace(listing, original)
    found["restored"] = run(exact="20100", validate_gets=3, validated_reuses=2,
                           invalidated_discards=1)
    assert found["restored"] == {"metadata_whole": 0, "metadata_validate": 1, "manifest_list": 1,
                                 "manifest_list_validate": 1, "manifest": 0, "manifest_validate": 1}
    # the provider revokes the object between statements, credentials unchanged
    origin.refused.add(listing)
    found["revoked"] = run(error="read denied", failures=1, validate_gets=2, validated_reuses=1,
                           invalidated_discards=0, auth_failures=1)
    origin.refused.discard(listing)
    found["after_revocation"] = run(exact="20100", validate_gets=2, validated_reuses=2,
                                    invalidated_discards=0, auth_failures=0)
    assert found["after_revocation"] == {"metadata_whole": 0, "metadata_validate": 1,
                                         "manifest_list": 1, "manifest_list_validate": 0,
                                         "manifest": 0, "manifest_validate": 1}
    # gone
    origin.remove(listing)
    found["gone"] = run(error="not found", failures=1, validate_gets=2, validated_reuses=1,
                        invalidated_discards=1, auth_failures=0)
    origin.replace(listing, original)
    found["after_gone"] = run(exact="20100", validate_gets=2, validated_reuses=2,
                              invalidated_discards=0, auth_failures=0)
    # a full body to the ranged probe: unqualified
    origin.unqualified.add(listing)
    found["full_body"] = run(exact="20100", validate_gets=3, validated_reuses=2,
                             invalidated_discards=1)
    assert found["full_body"] == {"metadata_whole": 0, "metadata_validate": 1, "manifest_list": 1,
                                  "manifest_list_validate": 1, "manifest": 0, "manifest_validate": 1}
    origin.unqualified.discard(listing)
    found["after_full_body"] = run(exact="20100", validate_gets=2, validated_reuses=2,
                                   invalidated_discards=0, auth_failures=0)
    assert found["after_full_body"] == {"metadata_whole": 0, "metadata_validate": 1,
                                        "manifest_list": 1, "manifest_list_validate": 0,
                                        "manifest": 0, "manifest_validate": 1}, \
        "an unqualified object is fetched plainly and never asked about again"
    assert listing in store.unqualified, "the model agrees"
    return found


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
        "arms": ARMS,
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


def probe_way_back(backend, origin, objects, relation, arm, store):
    """The way back to the defaults (spec 23 §9) reaches the core as well as
    the setting. After a session set the two reuse settings of §9 off,
    `RESET` and `SET ... = DEFAULT` must leave the defaults in force, and so
    must the end of a transaction that set them locally, whether it rolls
    back or commits. After each, `pg_settings` must show both settings at
    their default from the default source, and a statement must then have
    the defaults' shape. Inside the transaction the same statement has the
    shape with both off, so the local settings are known to have reached the
    core before the transaction ended. A hook that stopped short of the
    default would leave the setting reading `statement` and `on` while the
    core still shares nothing and sends a HEAD. The arm's other settings
    stay as the arm set them: in the validate arm these statements validate
    like every other, against the model of the store."""
    table, template, value, scans, _, _ = WORKLOADS["w2_three_scans"]
    statement = template.format(t=relation)
    files, manifests = TABLE_SHAPE[table]
    both_off = "SET lakehouse.reuse_scope = off; SET lakehouse.skip_file_head = off; "
    local = ("SET LOCAL lakehouse.reuse_scope = off; "
             "SET LOCAL lakehouse.skip_file_head = off; ")

    def defaults_again(name, found, **extra):
        """Both settings back at their default from the default source, and
        the statement with the defaults' shape: three scans of one table, one
        walk and no HEAD."""
        rows = check_defaults(backend)
        sample = measure_in(backend, origin, objects, store, statement, arm)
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
        backend.must(both_off)
        backend.must(way)
        defaults_again(name, found)
    for name, end in (("rolled_back_set_local", "ROLLBACK;"),
                      ("committed_set_local", "COMMIT;")):
        check_defaults(backend)
        inside = measure_in(backend, origin, objects, store, f"BEGIN; {local}{statement}",
                            arm)
        assert inside["output"] == str(value), (name, inside["output"], value)
        # three scans, three walks from one answer and a HEAD per file: both
        # settings are off
        check(inside, scans=scans, walks=scans, manifests=manifests, files=files,
              skip_head=False, answers=1)
        backend.must(end)
        defaults_again(name, found, inside=inside["requests"])
    return found


def run_probes(backend, origin, objects, tag, samples, arm, store):
    """The probes run with the settings on, set explicitly, so that they can
    catch reuse, a HEAD and an unvalidated read; in the validate arm they
    run with validation too. The default arm sets none of the three and must
    see the same shape as on."""
    # the settings the probes run under: on, or validate in that arm; the
    # default arm sets nothing and is held to the on shape
    probe_arm = "default" if arm == "default" else VALIDATES if arm == VALIDATES else "on"
    if arm != "default":
        set_arm(backend, probe_arm)
    found = {}
    for face in ("fdw", "managed"):
        found[f"w6_after_blind_commit/{face}"] = probe_next_statement(
            backend, origin, objects, f"{tag}_{face}_small", probe_arm, samples, store,
            face == "fdw")
    for face in ("fdw", "managed"):
        # the planner's checks read tables without local statistics: one per
        # check, so the second cursor's probe has none left to give
        fresh = (f"{tag}_fdw_wide", f"{tag}_fdw_beta_small") if face == "fdw" else ()
        found[f"w5_cursor_and_scans_outside_the_executor/{face}"] = probe_cursor(
            backend, origin, objects, f"{tag}_{face}_small", tag, probe_arm, store, fresh)
    found["config_memory"] = probe_config_memory(backend, origin, objects,
                                                 f"{tag}_fdw_small", f"{tag}_fdw_wide",
                                                 f"{tag}_fdw_beta_small", probe_arm)
    found["w10_many_cursors"] = probe_many_cursors(backend, origin, objects,
                                                   f"{tag}_fdw_small", tag, probe_arm, store)
    found["w11_failed_planner_estimate"] = probe_failed_planner_estimate(
        backend, origin, objects, f"{tag}_fdw_gone", f"{tag}_fdw_missing")
    if arm != "paired":
        found.update(probe_way_back(backend, origin, objects, f"{tag}_fdw_small", arm, store))
    if arm == VALIDATES:
        found["w15_the_store_without_the_block_cache"] = probe_cache_off(
            backend, origin, objects, f"{tag}_fdw_small", store)
        found["w14_the_byte_cap_reaches_the_store"] = probe_byte_cap(
            backend, origin, objects, f"{tag}_fdw_small", tag, store)
        found["w12_the_validators_contract"] = probe_validation(
            backend, origin, objects, f"{tag}_fdw_small", tag, store)
    return found


def main():
    if not __debug__:
        raise RuntimeError("the reader-reuse smoke requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--arm", choices=sorted(ARMS) + ["paired"], default="off")
    parser.add_argument("--receipt", help="write every workload's samples to this JSON file")
    parser.add_argument("--samples", type=int, default=1, choices=range(1, 4),
                        help="samples per arm, 1-3 (RULES §10)")
    parser.add_argument("--pairs", type=int, default=3, choices=range(1, 4),
                        help="pairs of samples in --arm paired, 1-3 (RULES §10; which arm goes first alternates)")
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()
    paired = args.arm == "paired"
    arm = args.arm
    # a fresh session starts from the defaults; the read-path policy is pinned
    # and, in a single arm, so is that arm (the default arm sets nothing)
    settings = dict(SETTINGS)
    if not paired and arm != "default":
        settings.update(ARMS[arm])
    # the model of the validator's store, for the arms that validate
    store = Store(None)

    tag = "rr_" + uuid4().hex[:8]
    scratch = Path(tempfile.mkdtemp(prefix="reader-reuse-"))
    try:
        objects, origin = build_world(tag, scratch, args.latency_ms / 1000)
        store.objects = objects
        with origin.serve() as endpoint:
            backend = Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                check_read_window_default(backend)
                create_objects(backend, endpoint, tag, settings)
                kb = backend.must("SELECT setting FROM pg_settings WHERE name = 'lakehouse.cache_max_bytes_kb'")
                assert kb == settings["lakehouse.cache_max_bytes_kb"], kb
                # The default arm sets none of the three reuse settings, and
                # nothing else may have: its premise is checked before
                # anything runs.
                premise = check_arm_premise(backend) if arm == "default" else None
                receipt = {
                    "environment": environment(backend),
                    "arm": args.arm,
                    "settings": settings,
                    "settings_sources": backend.must(SETTINGS_ROWS).splitlines(),
                    "default_arm_premise": premise,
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
                                backend, origin, objects, store, name, relation, function,
                                args.pairs)
                        else:
                            workloads[f"{name}/{face}"] = run_workload(
                                backend, origin, objects, store, name, relation, function,
                                args.arm, args.samples)
                workloads.update(run_probes(backend, origin, objects, tag, args.samples, arm,
                                            store))
                # The probes ran with the settings on. count(*) runs with this
                # arm's settings again, set explicitly; the paired arm, which
                # selects none, sets all three off. The default arm sets
                # none, here as anywhere.
                count_arm = "off" if paired else arm
                if count_arm != "default":
                    set_arm(backend, count_arm)
                receipt["count_star"] = run_count_stars(backend, origin, objects, tag,
                                                        count_arm, store)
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
