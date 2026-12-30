"""Local paired Parquet reader study. Requires a reserved Linux benchmark window.

Supply the bin directories of two isolated installed fork builds and the SF10
web_sales extract. Every round creates a fresh backend per client and mode.
JSON lines hold one synchronized query wave each. No external endpoint.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
from importlib import import_module
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns
from unittest.mock import patch

import psycopg
import psutil
import pyarrow.parquet as pq
from pinned_receipt import set_block_cache

from parquet_descriptor_summary import FULL_PAIR, LAYOUTS, MODES, order

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src/test/lakehouse/fixtures"))
fixture = import_module("fdw-file-open-admission-check")
embedded = import_module("embedded_reader_fixture")
PIN = "b60d4778aa06c8bf8814ef99aaa519e41e3ee9f27e039ceb0287edcc9b2c3be7"
N = 262144
ROOT = fixture.root


def inputs(source, directory, layout):
    if layout in ("pressure", "dense"):
        values = list(range(N))
    else:
        if hashlib.sha256(source.read_bytes()).hexdigest() != PIN:
            raise ValueError("expected the pinned SF10 web_sales Parquet extract")
        values = next(pq.ParquetFile(source).iter_batches(N, columns=["ws_order_number"]))[0].to_pylist()
        assert len(values) == N and None not in values
    values.sort()
    lo, hi = values[N // 2], values[N // 2 + 255]
    expected = sorted(x for x in values if lo <= x <= hi)
    if layout != "sorted":
        random.Random(736).shuffle(values)
    vector = json.loads(embedded.VECTOR_PATH.read_text())
    vector["schema"] = vector["schema"][:1]
    vector["position_deletes"] = vector["equality_deletes"] = []
    size = N // 8
    vector["data_files"] = [
        dict(id=f"part-{i}.parquet", physical_fields=[dict(id=7, name="score")],
             data_sequence_number=4, rows=[[x] for x in values[i:i+size]],
             row_group_size={"pressure": 128, "dense": 48}.get(layout, 8192))
        for i in range(0, N, size)
    ]
    write = pq.write_table

    def indexed(*args, **kwargs):
        write(*args, **kwargs, use_dictionary=False, write_batch_size=512,
              data_page_size=4096, write_page_index=True)

    with patch.object(pq, "write_table", indexed):
        pointer = embedded.materialize(vector, directory, ROOT)
    objects = {"/warehouse/ns/events/" + str(p.relative_to(directory)): p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    metadata = json.dumps({"metadata-location": ROOT + "/" + str(pointer.relative_to(directory))}).encode()
    query = f"SELECT score FROM events WHERE score >= {lo} AND score <= {hi}"
    return metadata, objects, query, expected, vector["table"]["snapshot_id"]


def origins(metadata, objects, events):
    def catalog(method, path, headers):
        events.append(("catalog", 0))
        if method != "GET":
            return 404, [], b""
        if path.split("?")[0] == "/v1/config":
            return 200, [("Content-Length", "2")], b"{}"
        if path == "/v1/namespaces/ns/tables/events":
            return 200, [("Content-Length", str(len(metadata)))], metadata
        return 404, [], b""

    tags = {path: '"' + hashlib.sha256(data).hexdigest()[:32] + '"' for path, data in objects.items()}

    def storage(method, path, headers):
        payload = objects[path]
        if headers.get("If-Match", tags[path]) != tags[path]:
            return 412, [], b""
        response = [("ETag", tags[path]), ("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")]
        code = 200
        if "Range" in headers:
            first, last = map(int, headers["Range"].removeprefix("bytes=").split("-"))
            last = min(last, len(payload) - 1)
            response.append(("Content-Range", f"bytes {first}-{last}/{len(payload)}"))
            payload = payload[first:last+1]
            code = 206
        events.append((method, len(payload) if method == "GET" else 0))
        return code, response + [("Content-Length", str(len(payload)))], payload

    return catalog, storage


def start(stack, bindir, endpoint, storage, pin):
    lib = Path(subprocess.check_output([bindir / "pg_config", "--pkglibdir"], text=True).strip())
    sql = stack.enter_context(fixture.cluster(bindir, lib / "lakehouse.so", 2))
    sql(f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER source FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
            endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{storage}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER source OPTIONS
            (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE events(score bigint) SERVER source
            OPTIONS (table 'ns.events', snapshot_id '{pin}');
    """)
    return sql("SHOW unix_socket_directories")


def scan(conn, barrier, query, expected, timed):
    proc = psutil.Process(conn.info.backend_pid)
    def cpu():
        t = proc.cpu_times()
        return t.user + t.system
    barrier.wait(timeout=30)
    if timed:
        before = cpu()
        start_ns = perf_counter_ns()
    with conn.transaction(), conn.cursor(name="measure") as cur:
        cur.execute(query)
        first = cur.fetchone()
        if timed:
            first_ns = perf_counter_ns()
        rows = [first, *cur.fetchall()]
    if timed:
        end_ns = perf_counter_ns()
        used = cpu() - before
    assert sorted(row[0] for row in rows) == expected
    if not timed:
        return None
    return dict(start=start_ns, end=end_ns, first_ms=(first_ns-start_ns)/1e6,
                complete_ms=(end_ns-start_ns)/1e6, cpu_ms=round(used*1000),
                rss=proc.memory_info().rss)


def series(host, clients, mode, layout, rnd, events, query, expected, timed):
    with ExitStack() as stack:
        connections = []
        for _ in range(clients):
            conn = stack.enter_context(psycopg.connect(host=host, port=5432, user="postgres",
                                                       dbname="postgres", autocommit=True, options=""))
            with conn.cursor() as cur:
                set_block_cache(cur, 32 * 1024)
            conn.execute("""
                SET max_parallel_workers_per_gather=0;
                SET lakehouse.instance_cache=off;
                SET lakehouse.disk_cache_max_bytes=0;
                SET lakehouse.cross_execution_cache='16MB';
                SET lakehouse.skip_file_head=on;
                SET lakehouse.file_open_concurrency=1;
                SET lakehouse.stats_source=dynamic;
                SET statement_timeout='30s';
            """)
            if mode != "baseline":
                setting = "full" if mode == "previous_full" else mode
                conn.execute("SELECT set_config('lakehouse.parquet_metadata_cache', %s, false)", (setting,))
            if layout == "dense":
                conn.execute("SET statement_timeout='120s'")
                assert conn.execute("SHOW lakehouse.parquet_metadata_cache").fetchone()[0] == "full"
            connections.append(conn)
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=clients))
        # One cold/warm workload per arm and round. Profiling is a
        # separate untimed query, never a fourth timing sample.
        for turn in range(3):
            diagnostic = turn == 2
            measure = timed and not diagnostic
            if diagnostic:
                for conn in connections:
                    conn.execute("SET lakehouse.read_profile=on")
            events.clear()
            barrier = Barrier(clients)
            jobs = [pool.submit(scan, conn, barrier, query, expected, measure) for conn in connections]
            samples = [job.result() for job in jobs]
            timing = {}
            if measure:
                span = max(s["end"] for s in samples) - min(s["start"] for s in samples)
                timing = dict(wave_ms=span/1e6,
                              first_ms=max(s["first_ms"] for s in samples),
                              complete_ms=max(s["complete_ms"] for s in samples),
                              cpu_ms=sum(s["cpu_ms"] for s in samples),
                              rss=max(s["rss"] for s in samples))
            stats = [conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
                     for conn in connections] if diagnostic else []
            print(json.dumps(dict(layout=layout, mode=mode, clients=clients, round=rnd,
                                  turn=turn, diagnostic=diagnostic, rows=len(expected),
                                  load=os.getloadavg()[0], **timing,
                                  counts=Counter(k for k, _ in events), probes=events.count(("GET", 1)),
                                  bytes=sum(n for _, n in events),
                                  work=[s.get("parquet_metadata") for s in stats],
                                  memory=[s.get("parquet_retention") for s in stats])), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("baseline", "candidate", "source"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--rounds", type=int, choices=(1, 2, 3), default=3)
    parser.add_argument("--timed", action="store_true", help="requires an active benchmark reservation")
    parser.add_argument("--full-pair", action="store_true",
                        help="compare two full-mode builds on 5,464 small row groups")
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    layouts, modes = (("dense",), FULL_PAIR) if args.full_pair else (LAYOUTS, MODES)
    for layout in layouts:
        with ExitStack() as stack:
            directory = Path(stack.enter_context(TemporaryDirectory()))
            metadata, objects, query, expected, pin = inputs(args.source, directory, layout)
            events = []
            catalog, origin = origins(metadata, objects, events)
            endpoint = stack.enter_context(fixture.recorder(catalog))
            storage = stack.enter_context(fixture.recorder(origin))
            base, candidate = [start(stack, b, endpoint, storage, pin)
                               for b in (args.baseline, args.candidate)]
            for clients in (1, 4):
                for rnd in range(args.rounds if args.timed else 1):
                    for mode in order(modes, rnd):
                        series(base if mode in ("baseline", "previous_full") else candidate,
                               clients, mode, layout, rnd, events, query, expected, args.timed)


if __name__ == "__main__":
    main()
