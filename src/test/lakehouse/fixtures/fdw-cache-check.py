"""Qualify the block-cache switch at one pin with independent wire counts."""

import argparse
from collections import Counter
from contextlib import closing
from importlib import import_module
from itertools import product
import json
import math
import os
from pathlib import Path
import statistics
import time
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg

wire = import_module("scoped-read-check")

ROWS = 64000
SPLIT = 48000
PERIOD = 2048
BLOCK = 10
WARMUPS = 5
COUNTERS = ("Iceberg cache hits", "Iceberg cache misses", "Iceberg cache fetched bytes")


def relay(origin, counts):
    """Count completed requests independently of the extension's counters."""
    def request(method, path, headers):
        status, response_headers, body = wire.upstream(origin, method, path, headers)
        counts[method] += 1
        counts["body_bytes"] += len(body)
        if method == "GET" and headers.get("Range"):
            counts["range_GET"] += 1
        if method == "GET" and urlsplit(path).path.endswith(".parquet"):
            counts["parquet_GET"] += 1
            counts["parquet_bytes"] += len(body)
        if status >= 400:
            counts["errors"] += 1
        return status, response_headers, body

    return wire.recorder(request)


def backend_cpu_ticks(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(stat[11]) + int(stat[12])


def scan_plan(plan):
    if plan["Node Type"] == "Foreign Scan":
        return plan
    for child in plan.get("Plans", []):
        if scan := scan_plan(child):
            return scan
    return None


def measure(db, catalog, objects, query, reference, samples, totals):
    catalog.clear()
    objects.clear()
    pid = db.info.backend_pid
    cpu_before = backend_cpu_ticks(pid)
    for _ in range(samples):
        start = time.perf_counter_ns()
        row = db.execute(query).fetchone()
        totals["elapsed"].append((time.perf_counter_ns() - start) / 1_000_000)
        assert row == reference, (row, reference)
    totals["cpu_ticks"] += backend_cpu_ticks(pid) - cpu_before
    totals["catalog"].update(catalog)
    totals["object_store"].update(objects)


def empty_measurement():
    return {"elapsed": [], "cpu_ticks": 0, "catalog": Counter(), "object_store": Counter()}


def summarize(totals):
    elapsed = sorted(totals["elapsed"])
    samples = len(elapsed)
    cpu_ms = totals["cpu_ticks"] * 1000 / os.sysconf("SC_CLK_TCK")
    return {
        "samples": samples,
        "median_ms": statistics.median(elapsed),
        "p95_ms": elapsed[math.ceil(.95 * samples) - 1] if samples >= 20 else None,
        "p99_ms": elapsed[math.ceil(.99 * samples) - 1] if samples >= 100 else None,
        "cpu_ms_per_query": cpu_ms / samples,
        "catalog": dict(totals["catalog"]),
        "object_store": dict(totals["object_store"]),
    }


def set_flags(db, mode, pruning):
    db.execute("SET lakehouse.cache_enabled = " + mode)
    db.execute("SET lakehouse.rowgroup_pruning = " + pruning)


def run(db, catalog, objects, samples):
    cases = {}
    failures = []
    registered = db.execute("""
        SELECT name FROM pg_settings
        WHERE name IN ('lakehouse.cache_enabled', 'lakehouse.rowgroup_pruning')
        ORDER BY name
    """).fetchall()
    if registered != [("lakehouse.cache_enabled",), ("lakehouse.rowgroup_pruning",)]:
        failures.append({"registered_measurement_settings": registered})
    for shape, predicate in (("dense", "id > 0"), ("selective", "id > 15")):
        query = "SELECT count(seq), sum(seq), min(seq), max(seq) FROM pinned WHERE " + predicate
        expected = []
        for seq in range(1, ROWS):
            if seq > SPLIT and seq % PERIOD == 1:
                continue  # NULL predicate input
            row_id = 20 if seq > SPLIT and seq % PERIOD == 0 else 10
            if shape == "dense" or row_id == 20:
                expected.append((row_id, seq))
        seqs = [seq for _, seq in expected]
        reference = (len(seqs), sum(seqs), min(seqs), max(seqs))
        flags = list(product(("on", "off"), repeat=2))
        diagnostics = {}
        totals = {pair: empty_measurement() for pair in flags}
        for mode, pruning in flags:
            set_flags(db, mode, pruning)
            actual = db.execute(
                "SELECT id, seq FROM pinned WHERE " + predicate + " ORDER BY seq"
            ).fetchall()
            assert actual == expected, (shape, mode, pruning, len(actual))
            plan = db.execute("EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) " + query).fetchone()[0]
            scan = scan_plan(plan[0]["Plan"])
            assert scan is not None, plan
            diagnostics[mode, pruning] = {
                "explain_cache_delta": {name: scan[name] for name in COUNTERS},
                "files_pruned": scan.get("Iceberg files pruned", 0),
            }
            measure(db, catalog, objects, query, reference, WARMUPS, empty_measurement())

        # Rotate and reverse the treatments across timing blocks to reduce
        # drift. Keep the same connection and prepared statement.
        for index, start in enumerate(range(0, samples, BLOCK)):
            order = flags if index % 2 == 0 else list(reversed(flags))
            shift = (index // 2) % len(order)
            for mode, pruning in order[shift:] + order[:shift]:
                set_flags(db, mode, pruning)
                measure(db, catalog, objects, query, reference,
                        min(BLOCK, samples - start), totals[mode, pruning])

        measurements = {}
        for mode, pruning in flags:
            result = summarize(totals[mode, pruning]) | diagnostics[mode, pruning]
            label = f"cache_{mode}/pruning_{pruning}"
            measurements[label] = result
            assert result["object_store"]["GET"] > 0, (shape, label, result)
            assert result["catalog"].get("errors", 0) == 0, (shape, label, result)
            assert result["object_store"].get("errors", 0) == 0, (shape, label, result)
            counters = result["explain_cache_delta"]
            if mode == "off" and any(counters.values()):
                failures.append({"shape": shape, "mode": label, "cache_delta": counters})
            if mode == "on" and counters["Iceberg cache misses"] == 0:
                failures.append({"shape": shape, "mode": label, "reason": "cache unused"})
            expected_pruned = int(shape == "selective" and pruning == "on")
            if result["files_pruned"] != expected_pruned:
                failures.append({"shape": shape, "mode": label, "files_pruned": result["files_pruned"],
                                 "expected_pruned": expected_pruned})
        cases[shape] = {"reference": reference, "measurements": measurements}
    return cases, failures


def main():
    if not __debug__:
        raise RuntimeError("the cache fixture requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True, help="psycopg DSN for a fresh local test database")
    parser.add_argument("--catalog", default="http://127.0.0.1:8181", help="local catalog origin")
    parser.add_argument("--objects", default="127.0.0.1:9000", help="local S3 origin host:port")
    parser.add_argument("--samples", type=int, default=100)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")
    ns = "fdwcache_" + uuid4().hex
    table = f"iceberg.{ns}.fact"
    catalog = Counter()
    objects = Counter()
    wire.trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        wire.trino(f"CREATE TABLE {table} (id bigint, seq bigint) WITH (format_version = 2)")
        for start, stop in ((0, SPLIT), (SPLIT, ROWS)):
            wire.trino(f"""
                INSERT INTO {table}
                SELECT CASE WHEN seq <= {SPLIT} THEN 10
                            WHEN seq % {PERIOD} = 1 THEN NULL
                            WHEN seq % {PERIOD} = 0 OR seq = {ROWS} THEN 20
                            ELSE 10 END, seq
                FROM (SELECT n + i * 8000 + {start} AS seq
                      FROM UNNEST(sequence(1, 8000)) AS a(n)
                      CROSS JOIN UNNEST(sequence(0, {(stop - start) // 8000 - 1})) AS b(i))
            """)
        wire.trino(f"DELETE FROM {table} WHERE seq = {ROWS}")
        pin = int(wire.trino(f'SELECT snapshot_id FROM iceberg.{ns}."fact$history" '
                             "ORDER BY made_current_at DESC LIMIT 1"))
        files = wire.trino(f'SELECT content, count(*), sum(record_count) FROM iceberg.{ns}."fact$files" '
                           "GROUP BY content ORDER BY content").splitlines()
        assert files == ["0\t2\t64000", "1\t1\t1"], files
        with relay(urlsplit(args.catalog).netloc, catalog) as rest, relay(args.objects, objects) as s3:
            with closing(psycopg.connect(args.dsn, autocommit=True, prepare_threshold=0)) as db:
                version = db.execute("SELECT version()").fetchone()[0]
                db.execute(f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{rest}/catalog', warehouse 'smoke', s3_endpoint '{s3}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                        (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                    CREATE FOREIGN TABLE pinned (id bigint, seq bigint) SERVER lake
                        OPTIONS (table '{ns}.fact', snapshot_id '{pin}');
                    SET jit = off;
                """, prepare=False)
                cases, failures = run(db, catalog, objects, args.samples)
        print(json.dumps({"pin": str(pin), "files": files, "profile": os.uname().machine,
                          "pg": version, "jit": False, "warmups": WARMUPS,
                          "block_size": BLOCK, "cases": cases,
                          "failures": failures}, indent=2))
        if failures:
            raise SystemExit("FDW cache-switch contract failed")
    finally:
        wire.trino(f"DROP TABLE IF EXISTS {table}")
        wire.trino(f"DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
