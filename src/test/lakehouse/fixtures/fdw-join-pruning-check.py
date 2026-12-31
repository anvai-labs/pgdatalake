#!/usr/bin/env python3
"""Gap 3 (PR 7a): parallel + serial multi-key runtime join-key pruning.

Self-contained in-process Iceberg v2 Parquet tables behind one fake
catalog/object origin that can delay individual objects (no external
containers; runs identically on fork and stock PG19):

  fact     13 files: 12 with manifest bounds on d_date_sk / item_sk / sale_date
           (disjoint per file) and 1 without bounds (always kept)
  dim_date 2 files holding one join key each (250 and 450)
  dim_cap  1 file with a NULL, duplicate keys and a match at position 65
  dim_item 1 file holding two keys (2010, 2020)
  fact2    12 bounded files: nine hold rows for one of three keys and three
           are decoys outside every key
  dim2     3 files holding one key each (250, 450, 950)

Pins:
  1. Parallel Hash Join (INT4): the two dim_date files are delayed by
     different amounts, so different participants read different keys and the
     last one finishes late; every participant must probe with the union
     [250, 450] (lock-free DSM merge before PHJ_BUILD_HASH_INNER).
  1b. Parallel Hash Join with parallel_leader_participation = off: workers
     alone prune, and the leader's EXPLAIN shows the aggregated counters.
  1c. Three participants, three delayed build files, nine probe files that
     each match exactly one key: each participant observes one key only, so a
     participant probing with anything but the merged [250, 950] loses rows.
  2. Serial Hash Join over INT4, cross-type INT4 = INT8 and INT8 = INT4, and
     DATE keys before 1970 (negative Unix-epoch days, the +10957 offset).
  3. Two-level star join ((fact JOIN dim_date) JOIN dim_item): the key's
     attribute number is resolved through an intermediate hash join whose
     output renumbers it, and two ranges AND on one probe, in parallel and
     serial plans.
  4. JOIN_SEMI prunes; JOIN_LEFT and JOIN_ANTI keep the ordinary scan.
  5. An InitPlan parameter on the build scan (the q6 shape).
  6. Empty and all-NULL builds.
  7. A serial rescan retires pruning; serial and Gather rescans with a
     changing parameter return each pass's own rows.
  8. What the foreign face declines and the probe's own restriction: the
     count path is no build; a scan under a not-security-invoker view is not
     pruned while a security-invoker view of the same table is; a projected
     column of a user-defined type (a domain) keeps the ordinary scan.
"""
from contextlib import contextmanager
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import struct
import sys
from tempfile import TemporaryDirectory
import threading
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, manifest_with_bounds, physical_decimals, write_avro  # noqa: E402
from publication_fixture import sql_recorded as sql  # noqa: E402

UNIX_EPOCH = date(1970, 1, 1)


def enc_i32(v: int) -> bytes:
    return struct.pack("<i", v)


def enc_i64(v: int) -> bytes:
    return struct.pack("<q", v)


@contextmanager
def delayed_origins(objects, delays, *, keep_alive=False):
    """Fake REST catalog + object store; GETs of a path in `delays` sleep first."""
    calls = []

    class Origin(BaseHTTPRequestHandler):
        # Reuse sockets in the immutable predicate matrices only. Existing
        # request, concurrency and delay probes keep one socket per request.
        protocol_version = "HTTP/1.1" if keep_alive else "HTTP/1.0"
        disable_nagle_algorithm = keep_alive

        def respond(self):
            calls.append((self.command, self.path))
            if self.command in {"POST", "PUT", "DELETE"}:
                self.send_error(405)
                return
            if self.path not in objects:
                self.send_error(404)
                return
            if self.command == "GET" and delays.get(self.path):
                time.sleep(delays[self.path])
            data = objects[self.path]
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

    class Server(ThreadingHTTPServer):
        # A new connection that finds the queue full is tried
        # again only after a second, and then after two and four.
        request_queue_size = 128

    with Server(("127.0.0.1", 0), Origin) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}", calls
        finally:
            server.shutdown()
            thread.join()


def write_iceberg_table(directory: Path, location: str, table_uuid,
                        arrow_fields, ice_fields, files_spec, row_group_size=None,
                        decimal_as_integer=False):
    """Write an Iceberg v2 table from (file name, arrays, bounds-or-None) triples.

    Bounds are the lower and the upper ones by field ID, and may go on with the
    counts of values and of NULLs.

    `row_group_size` caps the rows a row group of a file holds, so that a file
    of few rows still has statistics of its own for each part of it.
    """
    schema = pa.schema(arrow_fields)
    ice_schema = {"type": "struct", "schema-id": 0, "fields": ice_fields}
    entries = []
    total_rows = 0
    for fname, arrays, bounds in files_spec:
        table = pa.Table.from_arrays(arrays, schema=schema)
        path = directory / fname
        pq.write_table(table, path, row_group_size=row_group_size,
                       store_decimal_as_integer=decimal_as_integer)
        rows = table.num_rows
        total_rows += rows
        data_file = {
            "content": 0,
            "file_path": f"{location}/{fname}",
            "file_format": "PARQUET",
            "partition": {},
            "record_count": rows,
            "file_size_in_bytes": path.stat().st_size,
        }
        if bounds is not None:
            data_file["lower_bounds"] = [{"key": k, "value": v} for k, v in bounds[0].items()]
            data_file["upper_bounds"] = [{"key": k, "value": v} for k, v in bounds[1].items()]
            for counted, counts in zip(("value_counts", "null_value_counts"), bounds[2:]):
                data_file[counted] = [{"key": k, "value": v} for k, v in counts.items()]
        entries.append({
            "status": 1, "snapshot_id": 1, "sequence_number": 1, "file_sequence_number": 1,
            "data_file": data_file,
        })
    manifest = directory / "data.avro"
    write_avro(manifest, manifest_with_bounds(), {
        "schema": json.dumps(ice_schema), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "data",
    }, entries)
    listing = directory / "snap.avro"
    write_avro(listing, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null",
        "sequence-number": "1", "format-version": "2",
    }, [{
        "manifest_path": f"{location}/data.avro",
        "manifest_length": manifest.stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": 1, "added_files_count": len(entries),
        "existing_files_count": 0, "deleted_files_count": 0,
        "added_rows_count": total_rows, "existing_rows_count": 0, "deleted_rows_count": 0,
    }])
    metadata = {
        "format-version": 2,
        "table-uuid": str(table_uuid),
        "location": location,
        "last-sequence-number": 1,
        "last-updated-ms": 1700000000000,
        "last-column-id": max(f["id"] for f in ice_fields),
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "current-snapshot-id": 1,
        "snapshots": [{
            "snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1700000000000,
            "manifest-list": f"{location}/snap.avro", "summary": {"operation": "append"},
            "schema-id": 0,
        }],
    }
    (directory / "metadata.json").write_text(json.dumps(metadata))


def fid(name, arrow_type, field_id):
    return pa.field(name, arrow_type, metadata={"PARQUET:field_id": str(field_id)})


def build_tables(root: Path, db: str):
    tables = {}

    # fact: file f has d_date_sk in [100f, 100f + 99], item_sk in
    # [1000 (f mod 4), + 99] and sale_date in Unix days [-300 + 50f, + 49].
    fields = [
        fid("d_date_sk", pa.int32(), 1), fid("item_sk", pa.int64(), 2),
        fid("sale_date", pa.date32(), 3), fid("amt", pa.int32(), 4),
        fid("pad", pa.string(), 5),
    ]
    ice = [
        {"id": 1, "name": "d_date_sk", "required": False, "type": "int"},
        {"id": 2, "name": "item_sk", "required": False, "type": "long"},
        {"id": 3, "name": "sale_date", "required": False, "type": "date"},
        {"id": 4, "name": "amt", "required": False, "type": "int"},
        {"id": 5, "name": "pad", "required": False, "type": "string"},
    ]
    files = []
    for f in range(12):
        n = 200
        d_lo, i_lo, t_lo = f * 100, (f % 4) * 1000, -300 + f * 50
        arrays = [
            pa.array([None if r == 0 else d_lo + r % 100 for r in range(n)], type=pa.int32()),
            pa.array([None if r == 1 else i_lo + r % 100 for r in range(n)], type=pa.int64()),
            pa.array([None if r == 2 else UNIX_EPOCH + timedelta(days=t_lo + r % 50)
                      for r in range(n)], type=pa.date32()),
            pa.array([f * 1000 + r for r in range(n)], type=pa.int32()),
            pa.array([f"file_{f:02d}_row_{r:04d}_" + "x" * 64 for r in range(n)], type=pa.string()),
        ]
        bounds = (
            {1: enc_i32(d_lo), 2: enc_i64(i_lo), 3: enc_i32(t_lo)},
            {1: enc_i32(d_lo + 99), 2: enc_i64(i_lo + 99), 3: enc_i32(t_lo + 49)},
        )
        files.append((f"part-{f:02d}.parquet", arrays, bounds))
    # No manifest bounds: kept by every range, and it carries a row for each key.
    files.append(("part-12-nobounds.parquet", [
        pa.array([250, 450, 9999], type=pa.int32()),
        pa.array([2010, 2020, 9999], type=pa.int64()),
        pa.array([UNIX_EPOCH + timedelta(days=-175), UNIX_EPOCH + timedelta(days=-75),
                  UNIX_EPOCH + timedelta(days=500)], type=pa.date32()),
        pa.array([777001, 777002, 777003], type=pa.int32()),
        pa.array(["unbounded_0", "unbounded_1", "unbounded_2"], type=pa.string()),
    ], None))
    tables["fact"] = (fields, ice, files)

    # The declarations match, but part 02 contains 100.00 under
    # decimal(4,2) and 25:00:00 under time. Both can fail conversion.
    decimal = pa.decimal128(4, 2)
    gaps = []
    for name, arrays, bounds in files:
        values = [1] * len(arrays[0])
        times = [1] * len(values)
        if name == "part-02.parquet":
            values[50] = 10000
            times[50] = 90_000_000_000
        columns = [physical_decimals(decimal, values), pa.array(times, type=pa.time64("us"))]
        gaps.append((name, arrays[:2] + columns,
                     bounds and tuple({1: side[1], 2: side[2]} for side in bounds)))
    tables["typed_gap"] = (
        fields[:2] + [fid("amount", decimal, 4), fid("clock_time", pa.time64("us"), 5)],
        ice[:2] + [{"id": 4, "name": "amount", "required": False, "type": "decimal(4, 2)"},
                   {"id": 5, "name": "clock_time", "required": False, "type": "time"}],
        gaps)

    # The only invalid inputs are in the gap between 250 and 450. Both
    # conversions must still fail if their respective column is projected.
    bad_files = []
    for name, arrays, bounds in files:
        gap = name == "part-03.parquet"
        bad_files.append((name, [
            arrays[0], pa.array([50000 if gap else 1] * len(arrays[0]), type=pa.int32()),
            pa.array(["a\x00b" if gap else "a"] * len(arrays[0]), type=pa.string()),
        ], bounds and tuple({1: side[1]} for side in bounds)))
    tables["conversions"] = ([fields[i] for i in (0, 3, 4)],
                             [ice[i] for i in (0, 3, 4)], bad_files)

    # Withhold the gap file's bounds so only Parquet row-group statistics
    # can exclude those rows.
    tables["conversions_rg"] = (*tables["conversions"][:2], [
        (name, arrays, None if name == "part-03.parquet" else bounds)
        for name, arrays, bounds in bad_files])

    tables["dim_date"] = (
        [fid("d_date_sk", pa.int32(), 1), fid("d_date_sk_i8", pa.int64(), 2),
         fid("d_date", pa.date32(), 3), fid("d_month", pa.int32(), 4)],
        [{"id": 1, "name": "d_date_sk", "required": False, "type": "int"},
         {"id": 2, "name": "d_date_sk_i8", "required": False, "type": "long"},
         {"id": 3, "name": "d_date", "required": False, "type": "date"},
         {"id": 4, "name": "d_month", "required": False, "type": "int"}],
        [
            ("dd-0.parquet", [
                pa.array([250, None, 950], type=pa.int32()),
                pa.array([250, None, 950], type=pa.int64()),
                pa.array([UNIX_EPOCH + timedelta(days=-175), None,
                          UNIX_EPOCH + timedelta(days=175)], type=pa.date32()),
                pa.array([1, 1, 99], type=pa.int32()),
            ], None),
            ("dd-1.parquet", [
                pa.array([450, None, 1050], type=pa.int32()),
                pa.array([450, None, 1050], type=pa.int64()),
                pa.array([UNIX_EPOCH + timedelta(days=-75), None,
                          UNIX_EPOCH + timedelta(days=225)], type=pa.date32()),
                pa.array([2, 3, 99], type=pa.int32()),
            ], None),
        ])

    # File 2 covers (250,2050). Both marginal sets overlap, but only
    # the 65th aligned pair matches. The other input staggers NULLs.
    tables["dim_pair"] = (
        [fid("k", pa.int32(), 1), fid("v", pa.int64(), 2), fid("pos", pa.int32(), 3)],
        [{"id": 1, "name": "k", "required": False, "type": "int"},
         {"id": 2, "name": "v", "required": False, "type": "long"},
         {"id": 3, "name": "pos", "required": False, "type": "int"}],
        [("pairs.parquet", [
            pa.array([250, 450] * 32 + [250, 450, 250, None, 150], type=pa.int32()),
            pa.array([50, 2050] * 32 + [2050, None, 2050, 50, 1050], type=pa.int64()),
            pa.array(range(1, 70), type=pa.int32()),
        ], None)])

    # Two crossed pairs, 997 distinct misses, then two matching pairs.
    misses = list(range(-997, 0))
    tables["dim_wide"] = (*tables["dim_pair"][:2], [
        ("wide.parquet", [
            pa.array([250, 450] + misses + [250, 450], type=pa.int32()),
            pa.array([50, 2050] + misses + [2050, 50], type=pa.int64()),
            pa.array(range(1, 1002), type=pa.int32()),
        ], None)])

    # Independent omission of two staggered NULLs creates a false pair
    # alignment after 257 complete misses, hiding the real late match.
    tables["dim_staggered"] = (*tables["dim_pair"][:2], [
        ("staggered.parquet", [
            pa.array(misses[:257] + [450, 250, None], type=pa.int32()),
            pa.array(misses[:257] + [None, 2050, 50], type=pa.int64()),
            pa.array(range(1, 261), type=pa.int32()),
        ], None)])

    tables["dim_cap"] = (
        [fid("k", pa.int32(), 1), fid("pos", pa.int32(), 2)],
        [{"id": 1, "name": "k", "required": False, "type": "int"},
         {"id": 2, "name": "pos", "required": False, "type": "int"}],
        [("cap.parquet", [
            pa.array([None] + [250] * 63 + [450, 350], type=pa.int32()),
            pa.array(range(66), type=pa.int32()),
        ], None)])

    tables["dim_item"] = (
        [fid("i_item_sk", pa.int64(), 1), fid("i_item_sk_i4", pa.int32(), 2),
         fid("i_cat", pa.int32(), 3)],
        [{"id": 1, "name": "i_item_sk", "required": False, "type": "long"},
         {"id": 2, "name": "i_item_sk_i4", "required": False, "type": "int"},
         {"id": 3, "name": "i_cat", "required": False, "type": "int"}],
        [("di-0.parquet", [
            pa.array([2010, 2020, 3050], type=pa.int64()),
            pa.array([2010, 2020, 3050], type=pa.int32()),
            pa.array([10, 10, 99], type=pa.int32()),
        ], None)])

    # fact2 / dim2: nine probe files, three per key, interleaved with three
    # decoys whose only value lies outside every key.
    key_of_file = {0: 250, 5: 250, 11: 250, 1: 450, 6: 450, 7: 450,
                   2: 950, 3: 950, 8: 950, 4: 1300, 9: 1300, 10: 1300}
    files = []
    values = []
    for f in range(12):
        key = key_of_file[f]
        matching = [f * 1000 + r for r in range(10)]
        if key != 1300:
            values.extend(matching)
        arrays = [
            pa.array([key] * 10 + [None] * 10, type=pa.int32()),
            pa.array(matching + [f * 1000 + 10 + r for r in range(10)], type=pa.int32()),
        ]
        files.append((f"part-{f:02d}.parquet", arrays, ({1: enc_i32(key)}, {1: enc_i32(key)})))
    tables["fact2"] = (
        [fid("k", pa.int32(), 1), fid("v", pa.int32(), 2)],
        [{"id": 1, "name": "k", "required": False, "type": "int"},
         {"id": 2, "name": "v", "required": False, "type": "int"}],
        files)
    tables["dim2"] = (
        [fid("k", pa.int32(), 1)],
        [{"id": 1, "name": "k", "required": False, "type": "int"}],
        [(f"d2-{i}.parquet", [pa.array([key], type=pa.int32())], None)
         for i, key in enumerate((250, 450, 950))])

    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    namespace = f"/v1/enrolled/namespaces/{db}"
    for name, (fields, ice, files) in tables.items():
        directory = root / name
        directory.mkdir()
        location = f"s3://warehouse/{db}/{name}"
        write_iceberg_table(directory, location, uuid4(), fields, ice, files)
        for path in directory.iterdir():
            objects[f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
        objects[f"{namespace}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata.json",
            "metadata": json.loads((directory / "metadata.json").read_bytes()),
        }).encode()
    return objects, sum(values)


def iter_plans(node):
    yield node
    for child in node.get("Plans", []):
        yield from iter_plans(child)


def scan_node(plan_root, relation):
    for node in iter_plans(plan_root):
        if node.get("Node Type") == "Foreign Scan" and node.get("Relation Name") == relation:
            return node
    raise AssertionError(f"no Foreign Scan on {relation} in plan: {plan_root}")


def count_data_gets(calls, db, table):
    prefix = f"/warehouse/{db}/{table}/part-"
    return sum(1 for method, path in calls if method == "GET" and path.startswith(prefix))


def tuple_membership(db, serial):
    # Semantics only. No planner rewrite or increase in the runtime key cap.
    # Neither crossed pair matches. Independent IN lists would return both.
    probe = "SELECT count(*) FROM fact f WHERE "
    crossed = "VALUES (250,2020::bigint),(450,2010),(250,2020),(NULL,2010),(450,NULL)"
    unpaired = ("f.d_date_sk IN (250,450) AND f.item_sk IN (2010,2020)")
    assert sql(db, serial + probe + unpaired) == "2"
    for size, expected in [(999, "0"), (1000, "1"), (1001, "2")]:
        # Exactly size distinct non-null tuples. Include the last two
        # possible matches only at and beyond the proposed cutoff.
        keys = (f"{crossed} UNION ALL SELECT -i,-i FROM generate_series(1,997) i "
                f"UNION ALL SELECT k,v FROM (VALUES (1000,250,2010),(1001,450,2020)) "
                f"AS tail(pos,k,v) WHERE pos <= {size}")
        exists = (f"EXISTS (SELECT 1 FROM ({keys}) d(k,v) "
                  "WHERE d.k=f.d_date_sk AND d.v=f.item_sk)")
        membership = f"(f.d_date_sk,f.item_sk) IN ({keys})"
        for mode in ("off", "on"):
            prefix = serial + f"SET lakehouse.join_key_pruning={mode}; " + probe
            assert sql(db, prefix + exists) == expected, (size, mode)
            assert sql(db, prefix + membership) == expected, (size, mode)


def exercise(db, directory):
    objects, fact2_sum = build_tables(directory, db)
    delays = {}
    with delayed_origins(objects, delays) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE fact (
                d_date_sk int, item_sk bigint, sale_date date, amt int, pad text
            ) SERVER catalog OPTIONS (table '{db}.fact');
            CREATE FOREIGN TABLE dim_date (
                d_date_sk int, d_date_sk_i8 bigint, d_date date, d_month int
            ) SERVER catalog OPTIONS (table '{db}.dim_date');
            CREATE FOREIGN TABLE typed_gap (d_date_sk int, item_sk bigint, amount numeric(4,2), clock_time time)
                SERVER catalog OPTIONS (table '{db}.typed_gap');
            CREATE FOREIGN TABLE conversions (d_date_sk int, amt smallint, pad text)
                SERVER catalog OPTIONS (table '{db}.conversions');
            CREATE FOREIGN TABLE conversions_rg (d_date_sk int, amt smallint, pad text)
                SERVER catalog OPTIONS (table '{db}.conversions_rg');
            CREATE FOREIGN TABLE dim_pair (k int, v bigint, pos int)
                SERVER catalog OPTIONS (table '{db}.dim_pair');
            CREATE FOREIGN TABLE dim_staggered (k int, v bigint, pos int)
                SERVER catalog OPTIONS (table '{db}.dim_staggered');
            CREATE FOREIGN TABLE dim_wide (k int, v bigint, pos int)
                SERVER catalog OPTIONS (table '{db}.dim_wide');
            CREATE FOREIGN TABLE dim_cap (k int, pos int) SERVER catalog OPTIONS (table '{db}.dim_cap');
            CREATE FOREIGN TABLE dim_item (
                i_item_sk bigint, i_item_sk_i4 int, i_cat int
            ) SERVER catalog OPTIONS (table '{db}.dim_item');
            CREATE FOREIGN TABLE fact2 (k int, v int) SERVER catalog OPTIONS (table '{db}.fact2');
            CREATE FOREIGN TABLE dim2 (k int) SERVER catalog OPTIONS (table '{db}.dim2');
        """)

        ex = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
        # Scale estimates only, so even small dimensions can drive a real
        # parallel hash build with the leader sitting out.
        # sql() uses a fresh connection. Load the module before planning
        # so stock PostgreSQL also has the dynamic stats hook installed.
        preload = "DO $$ BEGIN PERFORM lakehouse.version(); END $$; "
        estimate = preload + "SET lakehouse.stats_source=dynamic; SET lakehouse.plan_rows_scale=128; "
        parallel = estimate + (
            "SET enable_nestloop = off; SET enable_mergejoin = off; "
            "SET enable_parallel_hash = on; SET max_parallel_workers_per_gather = 2; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; "
        )
        serial = estimate + (
            "SET enable_nestloop = off; SET enable_mergejoin = off; "
            "SET max_parallel_workers_per_gather = 0; "
        )
        assert sql(db, preload + "SHOW lakehouse.join_key_pruning") == "on"
        off, on = "SET lakehouse.join_key_pruning = off; ", ""

        # One ordinary predicate exercises metadata pruning and an Arrow
        # mask on both stock and fork builds. The comparison keeps NULLs.
        examined = "Iceberg Arrow mask rows examined"
        rejected = "Iceberg Arrow mask rows rejected"
        for clause, masks in (("d_date_sk=250", True), ("d_date_sk=250 OR pad ~ 'ZZZ'", False)):
            query = "SELECT amt FROM fact WHERE " + clause
            for switch in ("off", "on"):
                settings = serial + f"SET lakehouse.rowgroup_pruning={switch}; "
                scan = scan_node(json.loads(sql(db, settings + ex + query))[0]["Plan"], "fact")
                assert scan["Actual Rows"] == 3, scan
                if masks and switch == "on":
                    assert (scan[examined], scan[rejected], scan["Rows Removed by Filter"]) == (203, 199, 1), scan
                    assert scan["Lakehouse Pushdown"] == "static predicate candidate; PostgreSQL recheck"
                else:
                    assert examined not in scan and rejected not in scan, scan
                    assert scan["Rows Removed by Filter"] == 2400, scan

        def par_shapes(plan, label):
            nodes = list(iter_plans(plan))
            assert any(n["Node Type"] == "Hash Join" and n.get("Parallel Aware") for n in nodes), (label, plan)
            assert any(n["Node Type"] == "Gather" and n.get("Workers Launched", 0) >= 1
                       for n in nodes), (label, plan)

        # An upper filter must not suppress calls within the lower join.
        sql(db, "CREATE SEQUENCE marker")
        volatile = (
            "SELECT count(*),sum(f.amt) FROM (fact f JOIN dim_item i ON f.item_sk=i.i_item_sk "
            "AND nextval('marker') + f.amt - f.amt + i.i_cat - i.i_cat <= 6) "
            "JOIN dim_date d ON f.d_date_sk=d.d_date_sk WHERE i.i_cat=10 AND d.d_month IN (1,2); "
            "SELECT last_value FROM marker"
        )
        for mode in (off, on):
            assert sql(db, serial + mode + "SET join_collapse_limit=1; "
                       "ALTER SEQUENCE marker RESTART WITH 1; " + volatile) == "0|\n14"
            # Immutable arithmetic may still throw on a row outside the range.
            sql(db, serial + mode + "SELECT sum(f.amt) FROM fact f JOIN dim_date d "
                "ON f.d_date_sk=d.d_date_sk WHERE d.d_month IN (1,2) "
                "AND 100000/(f.amt-6001) >= -2147483647", error="22012")

        # Cached Gather plans can execute with the worker limit later
        # clamped to zero. In that case even the planned parallel join
        # may peek at the probe before a throwing sibling build.
        clamped = (
            "SET join_collapse_limit=1; SET plan_cache_mode=force_generic_plan; "
            "PREPARE p AS SELECT count(*), sum(f.amt) FROM (fact f JOIN fact2 x ON f.d_date_sk=x.k) "
            "JOIN dim_date d ON f.item_sk=d.d_date_sk_i8 WHERE d.d_month IN(1,2) "
            "AND 100000/(x.v-6001)>=-2147483647; EXPLAIN (COSTS OFF) EXECUTE p; "
            "SET max_parallel_workers_per_gather=0; EXECUTE p;"
        )
        for mode in (off, on):
            assert "Gather" in sql(db, parallel + mode + clamped, error="22012")

        # 1. Parallel Hash Join over INT4.  Each dim_date file is read by one
        #    participant and the 450 file is the late producer.
        q_par = (
            "SELECT count(*), sum(f.amt), min(f.d_date_sk), max(f.d_date_sk) "
            "FROM fact f JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "WHERE d.d_month IN (1, 2)"
        )
        want_par = "6|1566403|250|450"
        calls.clear()
        assert sql(db, parallel + off + q_par) == want_par
        gets_off = count_data_gets(calls, db, "fact")
        dd = {f"/warehouse/{db}/dim_date/dd-0.parquet": 0.25,
              f"/warehouse/{db}/dim_date/dd-1.parquet": 0.60}
        delays.update(dd)
        try:
            assert sql(db, parallel + on + q_par) == want_par, "parallel union lost rows"
            par_plan = json.loads(sql(db, parallel + on + ex + q_par))[0]["Plan"]
        finally:
            delays.clear()
        par_shapes(par_plan, "parallel")
        node = scan_node(par_plan, "fact")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join", 0) >= 9, node
        # One bounded pass without delays, to count the GETs it saves.
        calls.clear()
        assert sql(db, parallel + on + q_par) == want_par
        gets_on = count_data_gets(calls, db, "fact")
        assert gets_on * 2 < gets_off, (gets_on, gets_off)

        # 1b. The leader stays out of the build and the probe.
        delays.update(dd)
        try:
            assert sql(db, parallel + "SET parallel_leader_participation = off; " + on + q_par) == want_par
            no_lead = json.loads(sql(db, parallel + "SET parallel_leader_participation = off; "
                                       + on + ex + q_par))[0]["Plan"]
        finally:
            delays.clear()
        par_shapes(no_lead, "workers only")
        node = scan_node(no_lead, "fact")
        assert node.get("Iceberg observed join keys") == 2, node
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join", 0) >= 9, node

        # 1c. Three participants read one delayed build file each, so each
        #     observes one key.  Only the merged range keeps all nine files.
        # The lower build predicate fixes join orientation, and cannot
        # itself reject the decoys at k=1300 above the highest build key.
        q_union = "SELECT count(*), sum(f.v) FROM fact2 f JOIN dim2 d ON f.k = d.k WHERE d.k >= 250"
        want_union = f"90|{fact2_sum}"
        assert sql(db, parallel + off + q_union) == want_union
        delays[f"/warehouse/{db}/dim2/d2-0.parquet"] = 0.05
        delays[f"/warehouse/{db}/dim2/d2-1.parquet"] = 0.20
        delays[f"/warehouse/{db}/dim2/d2-2.parquet"] = 0.40
        try:
            for _ in range(3):
                assert sql(db, parallel + on + q_union) == want_union, ("three-way union lost rows", want_union)
            union_plan = json.loads(sql(db, parallel + on + ex + q_union))[0]["Plan"]
            assert sql(db, parallel + "SET parallel_leader_participation = off; " + on + q_union) == want_union
        finally:
            delays.clear()
        par_shapes(union_plan, "union")
        node = scan_node(union_plan, "fact2")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join") == 3, node

        # 2. Serial Hash Join: INT4, both cross-width integer equalities, DATE.
        #    File 0 may open before the build completes (serial prefetch), so
        #    the signed integer set keeps files 2 and 4 for d_date_sk, or
        #    2,6,10 for item_sk. The date range still keeps files 2..4.
        for label, q, want, min_skip in [
            ("serial_int4", q_par, "6|1566403|250|450", 9),
            ("serial_int4_eq_int8",
             "SELECT count(*), sum(f.amt) FROM fact f JOIN dim_date d "
             "ON f.d_date_sk = d.d_date_sk_i8 WHERE d.d_month IN (1, 2)",
             "6|1566403", 9),
            ("serial_int8_eq_int4",
             "SELECT count(*), sum(f.amt) FROM fact f JOIN dim_item i "
             "ON f.item_sk = i.i_item_sk_i4 WHERE i.i_cat = 10",
             "14|1626783", 8),
            ("serial_date",
             "SELECT count(*), sum(f.amt), min(f.sale_date)::text, max(f.sale_date)::text "
             "FROM fact f JOIN dim_date d ON f.sale_date = d.d_date "
             "WHERE d.d_month IN (1, 2)",
             "10|1578803|1969-07-10|1969-10-18", 8),
        ]:
            assert sql(db, serial + off + q) == want, label
            calls.clear()
            assert sql(db, serial + on + q) == want, label
            if label in ("serial_int4", "serial_int4_eq_int8"):
                # File 3 is wholly inside [250,450] and contains neither key.
                assert ("GET", f"/warehouse/{db}/fact/part-03.parquet") not in calls, label
            node = scan_node(json.loads(sql(db, serial + on + ex + q))[0]["Plan"], "fact")
            assert node.get("Iceberg completed join bound") is True, (label, node)
            expected_checks = 0 if label == "serial_date" else 1
            assert node.get("Iceberg sparse projection checks") == expected_checks, (label, node)
            assert node.get("Iceberg files skipped by join", 0) >= min_skip, (label, node)
            assert node.get("Iceberg retried empty bound probe") is False, (label, node)

        # Count non-NULL observations before deduplication. At 65, file 3
        # contains the last key and pruning with a prefix would lose two rows.
        for size, want in [(64, "192"), (65, "194")]:
            q = ("SELECT count(*) FROM fact f JOIN dim_cap d "
                 f"ON f.d_date_sk = d.k WHERE d.pos <= {size}")
            assert sql(db, serial + off + q) == want
            calls.clear()
            assert sql(db, serial + on + q) == want
            assert (("GET", f"/warehouse/{db}/fact/part-03.parquet") in calls) == (size == 65)
            node = scan_node(json.loads(sql(db, serial + on + ex + q))[0]["Plan"], "fact")
            assert node.get("Iceberg observed join keys") == size, node

        tuple_membership(db, serial)

        # Use the actual row scale to exercise a direct semi join. A
        # scaled build may instead get a uniqueness step and an inner join.
        direct = serial + "SET lakehouse.plan_rows_scale=1; "
        for size, want in [(64, "6"), (65, "8")]:
            q = ("SELECT count(*) FROM fact f WHERE EXISTS "
                 f"(SELECT 1 FROM dim_cap d WHERE f.d_date_sk = d.k AND d.pos <= {size})")
            assert sql(db, direct + off + q) == sql(db, serial + on + q) == want
            calls.clear()
            assert sql(db, direct + on + q) == want
            assert (("GET", f"/warehouse/{db}/fact/part-03.parquet") in calls) == (size == 65)
            plan = json.loads(sql(db, direct + on + ex + q))[0]["Plan"]
            assert any(n.get("Join Type") == "Semi" for n in iter_plans(plan))
            assert scan_node(plan, "dim_cap")["Actual Loops"] == 1
            assert scan_node(plan, "fact").get("Iceberg observed join keys") == size

        # Pin physical fallback for a direct build above the observation cap.
        # At 999 the scalar ranges overlap file 2, but no pair matches yet.
        for size, expected in [(64, "0"), (65, "0"), (256, "0"), (257, "0"),
                               (999, "0"), (1000, "2"), (1001, "4")]:
            q = ("SELECT count(*) FROM fact f WHERE EXISTS (SELECT 1 FROM dim_wide d "
                 f"WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos BETWEEN 1 AND {size})")
            assert sql(db, direct + off + q) == expected
            calls.clear()
            assert sql(db, direct + on + q) == expected
            # File 3 lies outside the second scalar range even on overflow.
            assert ("GET", f"/warehouse/{db}/fact/part-03.parquet") not in calls
            for part in ("02", "04"):
                fetched = ("GET", f"/warehouse/{db}/fact/part-{part}.parquet") in calls
                # File 02 first matches at 1,000. File 04 first matches
                # at 1,001, where paired coverage gives way to ranges.
                assert fetched == (size >= (1000 if part == "02" else 1001)), (size, part, fetched)
            plan = json.loads(sql(db, direct + on + ex + q))[0]["Plan"]
            assert any(n.get("Join Type") == "Semi" and n["Node Type"] == "Hash Join"
                       for n in iter_plans(plan)), plan
            build = scan_node(plan, "dim_wide")
            assert build["Actual Loops"] == 1 and build["Actual Rows"] == size, build
            assert scan_node(plan, "fact").get("Iceberg observed join keys") == 2 * size, plan

        staggered = ("SELECT count(*) FROM fact f WHERE EXISTS (SELECT 1 FROM dim_staggered d "
                     "WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos BETWEEN 1 AND 260)")
        assert sql(db, direct + off + staggered) == sql(db, direct + on + staggered) == "2"
        plan = json.loads(sql(db, direct + on + ex + staggered))[0]["Plan"]
        assert any(n.get("Join Type") == "Semi" and n["Node Type"] == "Hash Join"
                   for n in iter_plans(plan)), plan
        assert scan_node(plan, "fact").get("Iceberg observed join keys") == 518, plan

        # Matching pairs on rows 100 apart must both survive a semi join.
        for restriction, expected, expect_file in [
            ("d.pos <= 64", "0", False),  # both marginals match, no pair does
            ("d.pos BETWEEN 64 AND 65", "2", True),  # matching pair within budget
            ("d.pos <= 65", "2", True),  # the matching pair arrives after observation 64
            ("d.pos BETWEEN 66 AND 68", "2", True),  # equal key counts but misaligned NULLs
        ]:
            q = ("SELECT count(*) FROM fact f WHERE EXISTS (SELECT 1 FROM dim_pair d "
                 f"WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND {restriction})")
            assert sql(db, direct + off + q) == expected, restriction
            calls.clear()
            assert sql(db, direct + on + q) == expected
            plan = json.loads(sql(db, direct + on + ex + q))[0]["Plan"]
            assert any(n.get("Join Type") == "Semi" for n in iter_plans(plan)), plan
            assert scan_node(plan, "dim_pair")["Actual Loops"] == 1
            assert ("GET", f"/warehouse/{db}/fact/part-12-nobounds.parquet") in calls
            assert (("GET", f"/warehouse/{db}/fact/part-02.parquet") in calls) == expect_file, restriction

        # A scoped reader can open the next footer speculatively.
        # Pair (150,1050) keeps file 1, but file 2 must receive no GET.
        md = json.loads(objects[f"/warehouse/{db}/fact/metadata.json"])
        sql(db, f"""
            CREATE SERVER paired_scope FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', catalog_prefix 'enrolled', warehouse 'smoke',
                s3_endpoint '{endpoint}', s3_region 'us-east-1', storage_root '{md["location"]}',
                expected_table_uuid '{md["table-uuid"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER paired_scope OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE paired_fact (d_date_sk int, item_sk bigint, sale_date date,
                amt int, pad text) SERVER paired_scope OPTIONS (table '{db}.fact', snapshot_id '1');
        """)
        scoped = ("SELECT count(*) FROM paired_fact f WHERE EXISTS (SELECT 1 FROM dim_pair d "
                  "WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND (d.pos<=63 OR d.pos=69))")
        for width in (1, 2, 4):
            settings = direct + f"SET lakehouse.file_open_concurrency={width}; "
            for mode in (off, on):
                calls.clear()
                assert sql(db, settings + mode + scoped) == "2"
                assert ("GET", f"/warehouse/{db}/fact/part-01.parquet") in calls
                assert (("GET", f"/warehouse/{db}/fact/part-02.parquet") in calls) == (mode == off), width

        # A conversion-sensitive projection cannot narrow gaps between pairs.
        with_text = ("SELECT coalesce(sum(length(f.pad)),0) FROM fact f WHERE EXISTS "
                     "(SELECT 1 FROM dim_pair d WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos<=64)")
        wide_text = with_text.replace("dim_pair", "dim_wide").replace("d.pos<=64", "d.pos BETWEEN 1 AND 999")
        for query in (with_text, wide_text):
            calls.clear()
            assert sql(db, direct + on + query) == "0"
            assert ("GET", f"/warehouse/{db}/fact/part-02.parquet") in calls
            plan = json.loads(sql(db, direct + on + ex + query))[0]["Plan"]
            assert scan_node(plan, "fact").get("Iceberg sparse projection checks") == 1, plan

        # Pair coverage would skip part 02 through 999. Sparse scalar
        # coverage would also skip it for keys 150 and 450.
        for expr, state in (("sum(f.amount)", "22003"), ("max(f.clock_time)", "22008")):
            gap = f"SELECT {expr} FROM typed_gap f WHERE EXISTS "
            for mode in (off, on):
                for size in (256, 257, 999, 1000, 1001):
                    query = gap + ("(SELECT 1 FROM dim_wide d WHERE f.d_date_sk=d.k AND f.item_sk=d.v "
                                   f"AND d.pos BETWEEN 1 AND {size})")
                    sql(db, direct + mode + query, error=state)
                query = gap + "(SELECT 1 FROM dim_pair d WHERE f.d_date_sk=d.k AND d.pos IN (2,69))"
                sql(db, direct + mode + query, error=state)
        # Unprojected fields cannot raise and must not disable pairing.
        query = ("SELECT count(*) FROM typed_gap f WHERE EXISTS (SELECT 1 FROM dim_wide d "
                 "WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos BETWEEN 1 AND 999)")
        calls.clear()
        assert sql(db, direct + on + query) == "0"
        assert ("GET", f"/warehouse/{db}/typed_gap/part-02.parquet") not in calls

        # A parameterized build retires the first pass's paired coverage.
        paired_rescan = (
            "SELECT m.cap,r.n FROM (VALUES (64),(65)) m(cap) CROSS JOIN LATERAL ("
            "SELECT count(*) AS n FROM fact f WHERE EXISTS (SELECT 1 FROM dim_pair d "
            "WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos <= (SELECT m.cap OFFSET 0)) "
            "LIMIT 1) r ORDER BY m.cap")
        assert sql(db, direct + off + paired_rescan) == sql(db, direct + on + paired_rescan) == "64|0\n65|2"
        plan = json.loads(sql(db, direct + on + ex + paired_rescan))[0]["Plan"]
        node = scan_node(plan, "fact")
        assert node.get("Iceberg rescan calls", 0) >= 1, node
        assert node.get("Iceberg completed join bound") is False, node

        # A built-in input function can still fail on valid Iceberg data.
        edge = (" FROM conversions f JOIN dim_date d ON f.d_date_sk=d.d_date_sk "
                "WHERE d.d_month IN (1,2)")
        for source in ("conversions", "conversions_rg"):
            join = edge.replace("conversions", source)
            for mode in (off, on):
                for expr, state in [("f.amt", "22003"), ("length(f.pad)", "22000")]:
                    sql(db, serial + mode + f"SELECT sum({expr})" + join, error=state)
        # Unprojected columns neither convert nor block sparse coverage.
        calls.clear()
        assert sql(db, serial + on + "SELECT count(*)" + edge) == "6"
        assert ("GET", f"/warehouse/{db}/conversions/part-03.parquet") not in calls

        # LIMIT 0 never pulls the probe, so no completed build and no proof.
        zero = ("SELECT f.amt FROM fact f JOIN dim_date d "
                "ON f.d_date_sk = d.d_date_sk WHERE d.d_month IN (1, 2) LIMIT 0")
        zero_node = scan_node(json.loads(sql(db, serial + on + ex + zero))[0]["Plan"], "fact")
        assert zero_node.get("Iceberg sparse projection checks", 0) == 0, zero_node

        # Two simultaneous hash clauses from one build. Both hints apply.
        multi = ("SELECT count(*), sum(f.amt) FROM fact f JOIN dim_date d "
                 "ON f.d_date_sk = d.d_date_sk AND f.sale_date = d.d_date "
                 "WHERE d.d_month IN (1,2)")
        for gucs in (serial, parallel):
            assert sql(db, gucs + off + multi) == sql(db, gucs + multi) == "2|1554003"
            node = scan_node(json.loads(sql(db, gucs + ex + multi))[0]["Plan"], "fact")
            assert node.get("Iceberg completed join bound") is True, node
            assert node.get("Iceberg observed join keys") == 4, node
        # Turning off static row-group pruning opts out of runtime narrowing too.
        disabled = "SET lakehouse.rowgroup_pruning = off; "
        node = scan_node(json.loads(sql(db, parallel + disabled + ex + q_par))[0]["Plan"], "fact")
        assert "Iceberg completed join bound" not in node, node

        # 3. Two-level star join: the upper key reaches fact through one
        #    intermediate hash join, and the two ranges AND on one probe.
        #    File 2 is the only bounded file matching both ranges (so 11 of 12
        #    are skipped in parallel; >=10 in serial if file 0 prefetched).
        q_star = (
            "SELECT count(*), sum(s.amt) "
            "FROM (SELECT f.item_sk, f.amt FROM fact f "
            "      JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "      WHERE d.d_month IN (1, 2)) s "
            "JOIN dim_item i ON s.item_sk = i.i_item_sk "
            "WHERE i.i_cat = 10"
        )
        want_star = "2|1554003"
        assert sql(db, serial + off + q_star) == want_star
        for label, gucs, min_skip in (("star_parallel", parallel, 11), ("star_serial", serial, 10)):
            assert sql(db, gucs + "SET join_collapse_limit = 1; " + on + q_star) == want_star, label
            node = scan_node(json.loads(sql(db, gucs + "SET join_collapse_limit = 1; "
                                             + on + ex + q_star))[0]["Plan"], "fact")
            assert node.get("Iceberg completed join bound") is True, (label, node)
            assert node.get("Iceberg files skipped by join", 0) >= min_skip, (label, node)

        # 4. JOIN_SEMI prunes; LEFT and ANTI keep the ordinary scan.
        q_semi = (
            "SELECT count(*), sum(f.amt) FROM fact f "
            "WHERE EXISTS (SELECT 1 FROM dim_date d "
            "              WHERE d.d_date_sk = f.d_date_sk AND d.d_month = 1)"
        )
        assert sql(db, parallel + off + q_semi) == "3|781201"
        assert sql(db, parallel + on + q_semi) == "3|781201"
        semi = json.loads(sql(db, parallel + on + ex + q_semi))[0]["Plan"]
        assert any(n.get("Join Type") == "Semi" for n in iter_plans(semi)), semi
        node = scan_node(semi, "fact")
        assert node.get("Iceberg completed join bound") is True, node
        for label, q in [
            ("left",
             "SELECT count(*), count(d.d_date_sk) FROM fact f "
             "LEFT JOIN dim_date d ON f.d_date_sk = d.d_date_sk AND d.d_month = 1"),
            ("anti",
             "SELECT count(*) FROM fact f "
             "WHERE NOT EXISTS (SELECT 1 FROM dim_date d "
             "                  WHERE d.d_date_sk = f.d_date_sk AND d.d_month = 1)"),
        ]:
            want = sql(db, parallel + off + q)
            assert sql(db, parallel + on + q) == want, (label, "outer join lost rows", want)
            node = scan_node(json.loads(sql(db, parallel + on + ex + q))[0]["Plan"], "fact")
            assert "Iceberg completed join bound" not in node, (label, node)

        # 5. An InitPlan parameter on the build scan.
        q_init = (
            "SELECT count(*), sum(f.amt) FROM fact f "
            "JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "WHERE d.d_month = (SELECT min(d_month) FROM dim_date WHERE d_month > 0)"
        )
        assert sql(db, parallel + off + q_init) == "3|781201"
        assert sql(db, parallel + on + q_init) == "3|781201"
        node = scan_node(json.loads(sql(db, parallel + on + ex + q_init))[0]["Plan"], "fact")
        assert node.get("Iceberg completed join bound") is True, node

        # 6. Empty and all-NULL builds match nothing.
        for pred in ("d.d_month = -1", "d.d_month = 3"):
            empty = ("SELECT count(*) FROM fact f JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
                     f"WHERE {pred}")
            for gucs in (parallel, serial):
                assert sql(db, gucs + off + empty) == sql(db, gucs + on + empty) == "0", pred

        # 7. Each pass of a rescan must use its own parameter's keys.
        q_rescan = (
            "SELECT m.mo, r.tot FROM (VALUES (1), (2)) m(mo) CROSS JOIN LATERAL ("
            "  SELECT coalesce(sum(f.amt), 0) AS tot FROM fact f "
            "  JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "  WHERE d.d_month = (SELECT m.mo OFFSET 0) LIMIT 1) r ORDER BY m.mo"
        )
        want_rescan = "1|781201\n2|785202"
        for label, gucs in (("serial", serial), ("parallel", parallel)):
            gucs += "SET enable_material=off; "
            assert sql(db, gucs + off + q_rescan) == want_rescan, label
            assert sql(db, gucs + on + q_rescan) == want_rescan, label
            plan = json.loads(sql(db, gucs + on + ex + q_rescan))[0]["Plan"]
            node = scan_node(plan, "fact")
            if label == "parallel":
                par_shapes(plan, "rescan")
                assert node.get("Iceberg completed join bound") is True, node
                assert node.get("Iceberg files skipped by join") == 22, node
                assert node.get("Iceberg observed join keys") == 2, node
                assert any(n["Node Type"] == "Gather" and n["Actual Loops"] == 2
                           for n in iter_plans(plan)), plan
            assert node.get("Iceberg rescan calls", 0) >= 1, (label, node)
            if label == "serial":
                # A serial rescan retires pruning for the rest of the scan.
                assert node.get("Iceberg completed join bound") is False, ("rescan must retire pruning", node)

        # 8. What the foreign face declines, and the probe's own restriction.
        #    Check the excluded shapes, not that each depends on only one rule.
        def pruned(plan):
            return [n.get("Relation Name") for n in iter_plans(plan)
                    if n.get("Node Type") == "Foreign Scan" and n.get("Iceberg completed join bound") is True]

        # 8a. The upper count path must not be observed as a build; both
        #     its missing relation and count flag are grounds to decline.
        q_count_build = ("SELECT d.k FROM dim2 d "
                         "JOIN (SELECT count(*) AS c FROM fact2) x ON d.k = x.c")
        want_count_build = sql(db, serial + off + q_count_build)
        assert sql(db, serial + on + q_count_build) == want_count_build
        count_plan = json.loads(sql(db, serial + on + ex + q_count_build))[0]["Plan"]
        assert any(n.get("Node Type") == "Foreign Scan" and "Relation Name" not in n
                   for n in iter_plans(count_plan)), ("the count path is not there", count_plan)
        assert pruned(count_plan) == [], ("the count path was observed as a build", count_plan)

        # 8b. A scan under another identity: a view that is not security
        #     invoker has its rows read as the view's owner (checkAsUser),
        #     its owner's current user included.  A security-invoker view
        #     reads as the caller and is pruned like the table.
        for label, options in (("invoker", "security_invoker = true"), ("definer", "security_invoker = false")):
            view = f"jp_v_{label}"
            sql(db, f"CREATE VIEW {view} WITH ({options}) AS SELECT k, v FROM fact2")
            q_view = q_union.replace("fact2 f", f"{view} f")
            assert sql(db, serial + off + q_view) == sql(db, serial + on + q_view), label
            view_plan = json.loads(sql(db, serial + on + ex + q_view))[0]["Plan"]
            assert bool(pruned(view_plan)) == (label == "invoker"), (label, view_plan)

        # 8c. A projected column of a type that is not built in can run its
        #     declared input function while the row is converted; a user-defined
        #     one may be volatile, so rows are never hidden from it.
        sql(db, "CREATE DOMAIN jp_dom AS int; "
                f"CREATE FOREIGN TABLE fact_dom (d_date_sk int, item_sk bigint, sale_date date, "
                f"amt jp_dom, pad text) SERVER catalog OPTIONS (table '{db}.fact')")
        q_dom = q_par.replace("fact f", "fact_dom f").replace("sum(f.amt)", "sum(f.amt::int)")
        assert sql(db, serial + off + q_dom) == want_par
        assert sql(db, serial + on + q_dom) == want_par, "the domain-typed probe lost rows"
        dom_plan = json.loads(sql(db, serial + on + ex + q_dom))[0]["Plan"]
        assert pruned(dom_plan) == [], ("a probe with a user-defined column type was pruned", dom_plan)
        # The same Iceberg table declared with the built-in type is pruned.
        assert pruned(json.loads(sql(db, serial + on + ex + q_par))[0]["Plan"]) == ["fact"]

        print(json.dumps({
            "case": "fdw-join-pruning",
            "parallel_fact_gets_off": gets_off,
            "parallel_fact_gets_on": gets_on,
            "parallel_files_skipped": scan_node(par_plan, "fact").get("Iceberg files skipped by join"),
            "union_files_skipped": scan_node(union_plan, "fact2").get("Iceberg files skipped by join"),
            "all_checks_passed": True,
        }), flush=True)


if __name__ == "__main__":
    db = f"jp_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
