"""Measure sparse and skewed grouped membership on a disposable stock PG19 FDW."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import csv
from importlib import import_module
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
from time import monotonic_ns
from urllib.parse import urlsplit

import duckdb
import psycopg2

from pinned_receipt import range_memory_setting

FIXTURES = Path(__file__).resolve().parents[2] / "src/test/lakehouse/fixtures"
sys.path.insert(0, str(FIXTURES))
fixture = import_module("grouped-membership-check")
MODES = ("off", "auto", "force")
CASES = {
    "sparse": ("sparse_key", "source_id", 2),
    "hot_mixed": ("hot_key", "source_id", 668),
    "hot_single": ("hot_key", "clustered_source_id", 0),
}
DATA = """
    CREATE TABLE signals AS SELECT i::integer AS serial_id,
        (CASE WHEN i=511 THEN 512 ELSE i END)::integer AS sparse_key,
        (CASE WHEN i<768 THEN 0 ELSE i END)::integer AS hot_key,
        (i % 7)::bigint AS source_id,
        (ntile(7) OVER (ORDER BY i) - 1)::bigint AS clustered_source_id FROM range(8192) t(i)
    ORDER BY i <> 512, i
"""


def membership_settings(sql):
    # Matrix cursors and fresh psql sessions must use the same 16 MiB pin.
    memory = range_memory_setting(sql)
    return f"""
    SET {memory}='16MB';
    SET search_path=remote; SET lakehouse.stats_source=dynamic;
    SET max_parallel_workers_per_gather=0; SET jit=off; SET work_mem='4MB';
    SET hash_mem_multiplier=2; SET lakehouse.instance_cache=off; SET lakehouse.skip_file_head=on;
    SET statement_timeout='60s'
    """


def counters(monitor):
    monitor.execute("SELECT temp_files, temp_bytes FROM pg_stat_database WHERE datname=current_database()")
    return monitor.fetchone()


def request_counts(calls, responses):
    counts = dict(object_get=0, object_head=0, object_list=0, catalog_get=0)
    for method, url in calls:
        parts = urlsplit(url)
        if parts.path.startswith("/v1/") and method == "GET":
            counts["catalog_get"] += 1
        elif parts.path.rstrip("/") == "/warehouse" and method == "GET":
            counts["object_list"] += 1
        elif parts.path.startswith("/warehouse/") and method in ("GET", "HEAD"):
            counts["object_" + method.lower()] += 1
        else:
            raise ValueError(f"Unexpected fixture request {method} {url}")
    assert Counter(calls) == Counter((method, path) for method, path, _ in responses)
    counts["object_body_bytes"] = sum(size for _, path, size in responses if path.startswith("/warehouse/"))
    return counts


def plan_shape(cur, statement):
    cur.execute("EXPLAIN (FORMAT JSON) " + statement)
    def nodes(plan):
        yield plan
        for child in plan.get("Plans", []):
            yield from nodes(child)
    plan = list(nodes(cur.fetchone()[0][0]["Plan"]))
    if any("count(DISTINCT" in n.get("Filter", "") for n in plan):
        return "grouped"
    if any("<>" in n.get("Join Filter", "") for n in plan):
        return "pairs"
    raise ValueError("Missing membership producer in EXPLAIN")


def execute(cur, statement, barrier):
    barrier.wait(timeout=15)
    start = monotonic_ns()
    cur.execute(statement)
    rows = cur.fetchall()
    end = monotonic_ns()
    # Each connection flushes pending per-database statistics before the
    # monitor takes the ending snapshot. Exclude this query from batch time.
    cur.execute("SELECT pg_stat_force_next_flush()")
    cur.fetchone()
    return start, end, rows


def measure(pool, readers, monitor, calls, responses, geometry, statistics, expected, writer):
    key, value, _ = CASES[geometry]
    stmt = fixture.membership(key, value)
    plans = {}
    for cycle, modes in enumerate((MODES, MODES, MODES[1:] + MODES[:1], MODES[2:] + MODES[:2])):
        # One warmup cycle then three cyclic timed batches per arm.
        warmup = cycle == 0
        for mode in modes:
            for cur in readers:
                cur.execute("SET lakehouse.grouped_membership=%s", (mode,))
            if warmup:
                shapes = {plan_shape(cur, stmt) for cur in readers}
                assert len(shapes) == 1, shapes
                plans[mode] = shapes.pop()
            files, size = counters(monitor)
            mark = len(calls)
            response_mark = len(responses)
            barrier = Barrier(len(readers))
            futures = [pool.submit(execute, cur, stmt, barrier) for cur in readers]
            results = [future.result() for future in futures]
            requests = request_counts(calls[mark:], responses[response_mark:])
            new_files, new_size = counters(monitor)
            assert all(rows == [(expected,)] for _, _, rows in results), results
            first = min(start for start, _, _ in results)
            last = max(end for _, end, _ in results)
            overlap = min(end for _, end, _ in results) - max(start for start, _, _ in results)
            assert overlap > 0 and new_files >= files and new_size >= size
            writer.writerow(dict(stats=statistics, geometry=geometry, readers=len(readers), mode=mode,
                                 warmup=int(warmup), shape=plans[mode], count_per_reader=expected,
                                 wall_ms=round((last - first) / 1e6, 3),
                                 overlap_ms=round(overlap / 1e6, 3) if len(readers) > 1 else "",
                                 temp_files=new_files-files, temp_bytes=new_size-size, **requests))


def signals_objects(oracle, directory):
    oracle.execute(DATA)
    bounds = {"lower_bounds": (0, 0, 0, 0, 0), "upper_bounds": (8191, 8191, 8191, 6, 6)}
    metrics = {name: [dict(key=i, value=v.to_bytes(w, "little", signed=True))
                      for i, (v, w) in enumerate(zip(values, (4, 4, 4, 8, 8)), 1)]
               for name, values in bounds.items()}
    # The materializer adds a second copy of the first row, then position-deletes it.
    assert oracle.execute("SELECT serial_id FROM signals LIMIT 1").fetchone() == (512,)
    return fixture.stock.iceberg("membership", oracle, directory, ["signals"], {"signals": metrics})


def run(bindir, module, output):
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        oracle = stack.enter_context(duckdb.connect())
        objects, ddl = signals_objects(oracle, Path(tmp))
        responses = []
        endpoint, calls = stack.enter_context(fixture.stock.origins(objects, responses=responses))
        sql = stack.enter_context(fixture.admission.cluster(bindir, module, 4))
        sql(f"""CREATE EXTENSION lakehouse; CREATE SCHEMA remote;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}',warehouse 'smoke',s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture',s3_secret_key 'fixture-secret'); {ddl}""")
        socket = sql("SHOW unix_socket_directories")
        def cursor():
            conn = stack.enter_context(closing(psycopg2.connect(host=socket, port=5432, dbname="postgres", user="postgres")))
            conn.autocommit = True
            return stack.enter_context(conn.cursor())
        monitor = cursor()
        readers = [cursor(), cursor()]
        setup = membership_settings(sql)
        for cur in readers:
            cur.execute(setup)
        readers[0].execute("SELECT count(*) FROM signals WHERE serial_id=512")
        assert readers[0].fetchone() == (1,)
        oracle.execute("BEGIN")
        oracle.execute("INSERT INTO signals SELECT * FROM signals WHERE serial_id=512")
        for geometry, (key, value, expected) in CASES.items():
            physical = expected if geometry == "hot_single" else expected + 1
            assert oracle.execute(fixture.membership(key, value)).fetchone() == (physical,)
        oracle.execute("ROLLBACK")
        for key, value, expected in CASES.values():
            assert oracle.execute(fixture.membership(key, value)).fetchall() == [(expected,)]
        def histogram(column):
            return oracle.execute(f"SELECT {column}, count(*) FROM signals GROUP BY 1 ORDER BY 1").fetchall()
        assert histogram("source_id") == histogram("clustered_source_id")
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=2))
        with output.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=(
                "stats geometry readers mode warmup shape count_per_reader wall_ms overlap_ms temp_files temp_bytes "
                "object_get object_head object_list catalog_get object_body_bytes").split(), lineterminator="\n")
            writer.writeheader()
            for statistics in ("fresh", "analyzed"):
                if statistics == "analyzed":
                    monitor.execute("ANALYZE remote.signals")
                for geometry, (_, _, expected) in CASES.items():
                    for width in (1, 2):
                        measure(pool, readers[:width], monitor, calls, responses, geometry, statistics, expected, writer)
                        stream.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", required=True, type=Path)
    parser.add_argument("--module", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires Python assertions")
    run(args.bindir.resolve(), args.module.resolve(strict=True), args.output)
