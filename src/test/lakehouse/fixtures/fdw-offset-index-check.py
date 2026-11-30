"""Qualify opt-in Parquet offset-index reads through stock and fork FDW."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import shake_128
from importlib import import_module
import json
import math
import os
import statistics
from threading import Event
import time
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg
from psycopg import sql
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.io import load_file_io
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

wire = import_module("scoped-read-check")
ROWS = 4096
GROUP_ROWS = 1024
PAGE_ROWS = 32
DELETE = 4032
NULL = 2133
SCHEMA = Schema(NestedField(1, "id", LongType()), NestedField(2, "seq", LongType()),
                NestedField(3, "measure", StringType()))


def input_rows():
    return [(None if pos == NULL else 20 if pos % PAGE_ROWS == 0 else 10,
             pos, f"{pos:0512}") for pos in range(ROWS)]


def write_file(relation, name, rows, **parquet_options):
    batch = pa.table({"id": pa.array([row[0] for row in rows], pa.int64()),
                      "seq": pa.array([row[1] for row in rows], pa.int64()),
                      "measure": [row[2] for row in rows]})
    stream = pa.BufferOutputStream()
    pq.write_table(batch, stream, **parquet_options)
    payload = stream.getvalue()
    meta = pq.read_metadata(pa.BufferReader(payload))
    path = relation.location() + f"/data/{name}.parquet"
    with relation.io.new_output(path).create() as target:
        target.write(payload.to_pybytes())
    return path, meta


def publish(catalog, namespace, name, indexed, io_options):
    relation = catalog.create_table((namespace, name), SCHEMA, properties={"format-version": "2"})
    relation.io = load_file_io(io_options, location=relation.location())
    path, meta = write_file(relation, name, input_rows(), row_group_size=GROUP_ROWS,
                            write_batch_size=PAGE_ROWS, data_page_size=16 << 10,
                            compression="NONE", use_dictionary=False, write_page_index=indexed)
    assert meta.num_row_groups == 4
    assert meta.row_group(0).column(2).has_offset_index == indexed
    relation.add_files([path])
    wire.trino(f"DELETE FROM iceberg.{namespace}.{name} WHERE seq = {DELETE}")
    files = wire.trino(f'SELECT content, count(*), sum(record_count) FROM iceberg.{namespace}."{name}$files" '
                       "GROUP BY content ORDER BY content").splitlines()
    assert files == [f"0\t1\t{ROWS}", "1\t1\t1"], (name, files)
    pin = int(wire.trino(f'SELECT snapshot_id FROM iceberg.{namespace}."{name}$history" '
                         "ORDER BY made_current_at DESC LIMIT 1"))
    chunks = [(c.data_page_offset, c.data_page_offset + c.total_compressed_size)
              for g in range(meta.num_row_groups)
              for c in (meta.row_group(g).column(i) for i in range(3))]
    return {"pin": str(pin), "route": "/" + path.removeprefix("s3://"),
            "later_chunks": chunks[3:], "data_end": max(end for _, end in chunks)}


class Trace:
    def __init__(self, endpoint, range_delay_ms=0):
        self.origin = urlsplit(endpoint).netloc
        self.requests = []
        self.pause = None
        self.reached = Event()
        self.release = Event()
        self.range_delay_ms = range_delay_ms

    def request(self, method, path, headers):
        span = headers.get("Range", "")
        if self.pause == (path, span.split("-")[0]) and not self.reached.is_set():
            self.reached.set()
            if not self.release.wait(10):
                return 503, [("Content-Length", "0")], b""
        if self.range_delay_ms and method == "GET" and span.startswith("bytes="):
            time.sleep(self.range_delay_ms / 1000)
        status, reply_headers, body = wire.upstream(self.origin, method, path, headers)
        assert status < 400, (method, path, status)
        self.requests.append((method, path, span, len(body)))
        return status, reply_headers, body


def sql_rows(db, table, suffix="ORDER BY seq"):
    return db.execute(f"SELECT id, seq, measure FROM {table} WHERE id > 15 {suffix}").fetchall()


def data_ranges(trace, table):
    return [(int(start), int(end) + 1, size)
            for method, route, span, size in trace.requests
            if method == "GET" and route == table["route"] and span.startswith("bytes=")
            for start, end in [span[6:].split("-")]]


def setup_fdw(db, catalog_url, s3, access, secret):
    db.execute("CREATE EXTENSION lakehouse")
    db.execute("SELECT lakehouse.version()")
    default = db.execute("SELECT setting FROM pg_settings WHERE name = 'lakehouse.offset_index_reads'")
    assert default.fetchone() == ("off",)
    db.execute(sql.SQL("""CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                             (endpoint {}, warehouse 'smoke', s3_endpoint {});
                         CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                             (s3_access_key {}, s3_secret_key {});
                         SET jit = off;
                         SET lakehouse.rowgroup_pruning = on;""").format(
                             *(sql.Literal(value) for value in (catalog_url, s3, access, secret))),
               prepare=False)


def check_cancel(db, dsn, table, trace, expected, index_start):
    pid = db.info.backend_pid
    trace.pause = (table["route"], f"bytes={index_start}")
    trace.reached.clear()
    trace.release.clear()
    notices = []
    db.execute("SET client_min_messages = debug1")
    db.add_notice_handler(lambda notice: notices.append(notice.message_primary))
    with closing(psycopg.connect(dsn, autocommit=True)) as control, ThreadPoolExecutor(1) as worker:
        future = worker.submit(sql_rows, db, "indexed_fact")
        try:
            assert trace.reached.wait(10), "no offset-index range reached the recorder"
            assert control.execute("SELECT pg_cancel_backend(%s)", (pid,)).fetchone() == (True,)
        finally:
            trace.release.set()
        try:
            future.result(timeout=15)
        except psycopg.errors.QueryCanceled as error:
            assert error.sqlstate == "57014"
        else:
            raise AssertionError("canceled portal returned rows")
    trace.pause = None
    released = [notice for notice in notices if "released FDW scan session and row reader" in notice]
    assert len(released) == 1, notices
    assert db.info.backend_pid == pid and sql_rows(db, "indexed_fact") == expected
    return {"sqlstate": "57014", "releases": len(released), "same_backend_retry_rows": len(expected),
            "paused_offset_index_start": index_start}


def exercise(dsn, namespace, catalog_url, s3, tables, trace, samples, access, secret):
    expected = [row for row in input_rows() if row[0] == 20 and row[1] != DELETE]
    with closing(psycopg.connect(dsn, autocommit=True, prepare_threshold=0)) as db:
        version = db.execute("SHOW server_version_num").fetchone()[0]
        setup_fdw(db, catalog_url, s3, access, secret)
        for name, table in tables.items():
            db.execute(f"""CREATE FOREIGN TABLE {name} (id bigint, seq bigint, measure text)
                          SERVER lake OPTIONS (table '{namespace}.{name}', snapshot_id '{table['pin']}')""")
        measurements = {}
        observed_ranges = {}
        for cache in ("on", "off"):
            db.execute(f"SET lakehouse.cache_enabled = {cache}")
            by_mode = {"on": [], "off": []}
            for sample in range(samples):
                modes = ("off", "on") if sample % 2 == 0 else ("on", "off")
                for mode in modes:
                    db.execute(f"SET lakehouse.offset_index_reads = {mode}")
                    trace.requests.clear()
                    start = time.perf_counter_ns()
                    assert sql_rows(db, "indexed_fact") == expected
                    elapsed = (time.perf_counter_ns() - start) / 1_000_000
                    ranges = data_ranges(trace, tables["indexed_fact"])
                    observed_ranges[mode] = set(ranges)
                    by_mode[mode].append((elapsed, len(ranges), sum(each[2] for each in ranges)))
            for mode, results in by_mode.items():
                times = sorted(row[0] for row in results)
                counts = {(row[1], row[2]) for row in results}
                assert len(counts) == 1, counts
                gets, size = counts.pop()
                measurements[f"cache_{cache}/offset_{mode}"] = {
                    "samples": samples, "median_ms": statistics.median(times),
                    "p95_ms": times[math.ceil(.95 * samples) - 1] if samples >= 20 else None,
                    "p99_ms": times[math.ceil(.99 * samples) - 1] if samples >= 100 else None,
                    "data_range_gets": gets, "data_range_bytes": size,
                }
            assert measurements[f"cache_{cache}/offset_on"]["data_range_gets"] < measurements[f"cache_{cache}/offset_off"]["data_range_gets"], measurements

        unindexed = []
        for mode in ("off", "on"):
            db.execute(f"SET lakehouse.offset_index_reads = {mode}")
            trace.requests.clear()
            assert sql_rows(db, "unindexed_fact") == expected
            unindexed.append(data_ranges(trace, tables["unindexed_fact"]))
        assert unindexed[0] == unindexed[1]
        trace.requests.clear()
        assert sql_rows(db, "indexed_fact", "LIMIT 1") == expected[:1]
        table = tables["indexed_fact"]
        first = data_ranges(trace, table)
        assert first
        assert all(end <= a or start >= b for start, end, _ in first for a, b in table["later_chunks"])
        only_hinted = observed_ranges["on"] - observed_ranges["off"]
        starts = sorted(start for start, _, _ in only_hinted if start >= table["data_end"])
        assert starts, "no offset-index range appeared beyond the data chunks"
        cancel = check_cancel(db, dsn, table, trace, expected, starts[0])
    return {"pg": version, "profile": "local Lakekeeper and S3 recorder", "jit": False,
            "indexed_pin": table["pin"], "unindexed_pin": tables["unindexed_fact"]["pin"],
            "rows": len(expected), "wire": measurements, "unindexed_gets": len(unindexed[0]),
            "limit_data_gets": len(first), "cancel": cancel}


def publish_mixed(catalog, namespace, io_options):
    name = "mixed_fact"
    relation = catalog.create_table((namespace, name), SCHEMA, properties={"format-version": "2"})
    relation.io = load_file_io(io_options, location=relation.location())
    layouts = {}
    settings = [
        ("wide_indexed", 2048, 512, "NONE", False, True, 16 << 10),
        ("wide_unindexed", 512, 512, "NONE", False, False, 16 << 10),
        ("compact_zstd", 1024, 128, "ZSTD", False, True, 4 << 10),
        ("dictionary_zstd", 256, 512, "ZSTD", True, True, 4 << 10),
        ("tiny_indexed", 32, 64, "SNAPPY", False, True, 4 << 10),
    ]
    for index, (label, count, width, codec, dictionary, indexed, page_size) in enumerate(settings):
        base = index * ROWS
        rows = [(None if i == 11 else 20 if i % 16 == 0 else 10, base + i,
                 shake_128(str(i % 8 if dictionary else i).encode()).hexdigest(width // 2))
                for i in range(count)]
        path, meta = write_file(relation, label, rows, row_group_size=GROUP_ROWS,
                                write_batch_size=PAGE_ROWS, data_page_size=page_size,
                                compression=codec, use_dictionary=dictionary,
                                write_page_index=indexed)
        measure = meta.row_group(0).column(2)
        assert measure.has_offset_index == indexed and measure.has_dictionary_page == dictionary
        if label == "compact_zstd":
            # The old candidate's footer threshold admits this chunk.
            assert measure.total_compressed_size >= 32 << 10
        layouts[label] = {"path": path, "route": "/" + path.removeprefix("s3://"),
                          "rows": rows, "codec": codec, "indexed": indexed,
                          "dictionary": dictionary, "row_groups": meta.num_row_groups,
                          "first_measure_chunk_bytes": measure.total_compressed_size}
        if index == 0:
            layouts[label]["later_chunks"] = [(c.data_page_offset, c.data_page_offset + c.total_compressed_size)
                                               for c in (meta.row_group(1).column(i) for i in range(3))]
    relation.add_files([layout["path"] for layout in layouts.values()])
    wire.trino(f"DELETE FROM iceberg.{namespace}.{name} WHERE seq = 2032")
    files = wire.trino(f'SELECT content, count(*), sum(record_count) FROM iceberg.{namespace}."{name}$files" '
                       "GROUP BY content ORDER BY content").splitlines()
    assert files == ["0\t5\t3872", "1\t1\t1"], files
    pin = wire.trino(f'SELECT snapshot_id FROM iceberg.{namespace}."{name}$history" '
                     "ORDER BY made_current_at DESC LIMIT 1")
    return str(int(pin)), layouts


def mixed_run(db, trace, layouts, expected, statement):
    trace.requests.clear()
    start = time.perf_counter_ns()
    actual = db.execute(statement).fetchall()
    elapsed = (time.perf_counter_ns() - start) / 1_000_000
    assert actual == expected, (statement, len(actual), len(expected))
    sizes = {name: data_ranges(trace, layout) for name, layout in layouts.items()}
    return {"latency_ms": elapsed,
            "files": {name: {"gets": len(ranges), "bytes": sum(r[2] for r in ranges),
                             "range_digest": shake_128(json.dumps(ranges).encode()).hexdigest(16)}
                      for name, ranges in sizes.items()},
            "object_gets": sum(method == "GET" for method, _, _, _ in trace.requests),
            "object_heads": sum(method == "HEAD" for method, _, _, _ in trace.requests)}


def exercise_mixed(dsn, namespace, catalog_url, s3, pin, layouts, trace, samples, access, secret):
    expected = [row for layout in layouts.values() for row in layout["rows"]
                if row[0] == 20 and row[1] != 2032]
    with closing(psycopg.connect(dsn, autocommit=True, prepare_threshold=0)) as db:
        version = db.execute("SHOW server_version_num").fetchone()[0]
        setup_fdw(db, catalog_url, s3, access, secret)
        db.execute(f"""CREATE FOREIGN TABLE mixed_fact (id bigint, seq bigint, measure text)
                       SERVER lake OPTIONS (table '{namespace}.mixed_fact', snapshot_id '{pin}')""")

        full = "SELECT id, seq, measure FROM mixed_fact WHERE id > 15 ORDER BY seq"
        first = "SELECT id, seq, measure FROM mixed_fact WHERE seq < 2048 AND id > 15 LIMIT 1"
        measurements = {}
        limit = {}
        for cache in ("on", "off"):
            db.execute(f"SET lakehouse.cache_enabled = {cache}")
            repeats = {"on": [], "off": []}
            for sample in range(samples if cache == "on" else 1):
                for mode in (("off", "on") if sample % 2 == 0 else ("on", "off")):
                    db.execute(f"SET lakehouse.offset_index_reads = {mode}")
                    repeats[mode].append(mixed_run(db, trace, layouts, expected, full))
            for mode, runs in repeats.items():
                elapsed = sorted(run.pop("latency_ms") for run in runs)
                assert all(run == runs[0] for run in runs)
                measurements[f"cache_{cache}/offset_{mode}"] = runs[0] | {
                    "samples": len(elapsed), "median_ms": statistics.median(elapsed),
                    "p95_ms": elapsed[math.ceil(.95 * len(elapsed)) - 1] if len(elapsed) >= 20 else None,
                }
                db.execute(f"SET lakehouse.offset_index_reads = {mode}")
                early = mixed_run(db, trace, layouts, expected[:1], first)
                wide = layouts["wide_indexed"]
                assert all(size["gets"] == 0 for name, size in early["files"].items() if name != "wide_indexed")
                assert all(end <= a or start >= b for start, end, _ in data_ranges(trace, wide)
                           for a, b in wide["later_chunks"])
                limit[f"cache_{cache}/offset_{mode}"] = early
    failures = []
    for cache in ("on", "off"):
        baseline = measurements[f"cache_{cache}/offset_off"]["files"]
        hinted = measurements[f"cache_{cache}/offset_on"]["files"]
        assert hinted["wide_indexed"]["gets"] < baseline["wide_indexed"]["gets"]
        for name in ("wide_unindexed", "compact_zstd", "dictionary_zstd", "tiny_indexed"):
            if hinted[name] != baseline[name]:
                failures.append({"cache": cache, "file": name,
                                 "ordinary": baseline[name], "hinted": hinted[name]})
    return {"pg": version, "pin": pin, "rows": len(expected), "jit": False,
            "modeled_delay_per_range_ms": trace.range_delay_ms,
            "layout": {name: {k: v for k, v in layout.items() if k not in ("path", "route", "rows", "later_chunks")}
                       for name, layout in layouts.items()},
            "full": measurements, "limit_1": limit, "failures": failures}


def main():
    if not __debug__:
        raise RuntimeError("the offset-index fixture requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", action="append", required=True)
    parser.add_argument("--samples", type=int, default=1)
    parser.add_argument("--mixed", action="store_true", help="qualify a mixed-layout snapshot")
    parser.add_argument("--range-delay-ms", type=float, default=0,
                        help="modeled delay before each ranged response")
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")
    if not 0 <= args.range_delay_ms <= 1000:
        parser.error("--range-delay-ms must be between 0 and 1000")
    catalog_url = os.environ.get("LH_CATALOG", "http://127.0.0.1:8181/catalog")
    s3_url = os.environ.get("LH_S3", "http://127.0.0.1:9000")
    access = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
    secret = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")
    io = {"s3.endpoint": s3_url, "s3.access-key-id": access, "s3.secret-access-key": secret,
          "s3.region": "us-east-1", "s3.force-virtual-addressing": "false"}
    catalog = load_catalog("offset_index_fixture", type="rest", uri=catalog_url, warehouse="smoke", **io)
    namespace = "offsetidx_" + uuid4().hex
    catalog.create_namespace(namespace)
    names = ("mixed_fact",) if args.mixed else ("indexed_fact", "unindexed_fact")
    try:
        if args.mixed:
            pin, layouts = publish_mixed(catalog, namespace, io)
        else:
            tables = {name: publish(catalog, namespace, name, indexed, io)
                      for name, indexed in zip(names, (True, False))}
        trace = Trace(s3_url, args.range_delay_ms)
        failed = False
        with wire.recorder(trace.request) as s3:
            for dsn in args.dsn:
                if args.mixed:
                    result = exercise_mixed(dsn, namespace, catalog_url, s3, pin, layouts, trace,
                                            args.samples, access, secret)
                    failed |= bool(result["failures"])
                else:
                    result = exercise(dsn, namespace, catalog_url, s3, tables, trace,
                                      args.samples, access, secret)
                print(json.dumps(result), flush=True)
        if failed:
            raise SystemExit("mixed-layout non-benefiting request trace changed")
    finally:
        for name in names:
            wire.trino(f"DROP TABLE IF EXISTS iceberg.{namespace}.{name}")
        wire.trino(f"DROP SCHEMA iceberg.{namespace}")


if __name__ == "__main__":
    main()
