"""Local paired Parquet reader study. Requires a reserved Linux benchmark window.

Supply the bin directories of two isolated installed fork builds (one for
--same-build) and the SF10 web_sales extract
(plus sibling web_returns for --broader). Every round creates a fresh backend per client and mode.
JSON lines hold one synchronized query wave each. No external endpoint.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, redirect_stdout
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
from time import clock_gettime_ns, monotonic_ns, perf_counter_ns
from unittest.mock import patch

import psycopg
import psutil
import pyarrow.parquet as pq
from aws_cost import RunCost
from pinned_receipt import set_block_cache, set_range_cache

from parquet_descriptor_probes import ProbeRecorder
from parquet_descriptor_workloads import PINS, WORKLOADS, prepare
from parquet_descriptor_summary import FULL_PAIR, LAYOUTS, MODES, SAME_LAYOUTS, SAME_MODES, block_kb, order

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src/test/lakehouse/fixtures"))
fixture = import_module("fdw-file-open-admission-check")
embedded = import_module("embedded_reader_fixture")
BIGINT_OID = 20
N = 262144
ROOT = fixture.root


def inputs(source, directory, layout):
    if layout in ("pressure", "dense"):
        values = list(range(N))
    else:
        if hashlib.sha256(source.read_bytes()).hexdigest() != PINS["sales_ship_date"]:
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
        if method == "GET" and ("list-type=" in path or "prefix=" in path):
            events.append(("LIST", 0))
            return 404, [], b""
        if path not in objects:
            events.append((method, 0))
            return 404, [], b""
        payload = objects[path]
        if headers.get("If-Match", tags[path]) != tags[path]:
            events.append((method, 0))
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


def start(stack, bindir, endpoint, storage, pin, *, identify=False, columns="score bigint",
          memory_budget=False, stock_diagnostics=None):
    lib = Path(subprocess.check_output([bindir / "pg_config", "--pkglibdir"], text=True).strip())
    module = lib / ("anvai_lake_fdw.so" if stock_diagnostics else "lakehouse.so")
    build = None
    if identify:
        digest = hashlib.sha256()
        for binary in (bindir / "postgres", module):
            digest.update(hashlib.sha256(binary.read_bytes()).digest())
        build = digest.hexdigest()
    sql = stack.enter_context(fixture.cluster(bindir, module, 2, memory_budget=memory_budget))
    sql(f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER source FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
            endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{storage}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER source OPTIONS
            (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE events({columns}) SERVER source
            OPTIONS (table 'ns.events', snapshot_id '{pin}');
    """)
    if stock_diagnostics:
        stock_diagnostics(sql)
    return sql("SHOW unix_socket_directories"), build


@contextmanager
def local_session(layout, *, memory_budget=False, reads=None):
    """Run one pinned SF10 projection in an isolated, untimed fork cluster."""
    with ExitStack() as stack:
        source = Path(os.environ["SF10_ROOT"]) / "web_sales/data.parquet"
        directory = Path(stack.enter_context(TemporaryDirectory()))
        metadata, objects, query, expected, pin, columns, _ = prepare(
            source, directory, layout, embedded, ROOT)
        catalog, origin = origins(metadata, objects, [])
        endpoint = stack.enter_context(fixture.recorder(catalog))
        probes = []
        paths = {path for path in objects if path.endswith(".parquet")}

        def observe(method, path, headers):
            result = origin(method, path, headers)
            if path in paths and method == "GET":
                if reads is not None:
                    reads.append((path, bool(headers.get("If-Match")), result[0]))
                if result[0] == 206 and headers.get("Range") == "bytes=0-0" and headers.get("If-Match"):
                    probes.append(path)
            return result

        storage = stack.enter_context(fixture.recorder(observe))
        host, _ = start(stack, Path(os.environ["PARQUET_FORK_BIN"]), endpoint, storage, pin,
                        columns=columns, memory_budget=memory_budget)
        yield host, query, expected, paths, probes


def configure_reader(conn, capacity_kb):
    with conn.cursor() as cur:
        set_block_cache(cur, capacity_kb)
        set_range_cache(cur, 16 * 1024, 0)
    conn.execute("""
        SET max_parallel_workers_per_gather=0;
        SET lakehouse.instance_cache=off;
        SET lakehouse.skip_file_head=on;
        SET lakehouse.file_open_concurrency=1;
        SET lakehouse.stats_source=dynamic;
        SET statement_timeout='30s';
    """)


def configure_local(conn, mode):
    configure_reader(conn, 32 * 1024)
    conn.execute("SELECT set_config('lakehouse.parquet_metadata_cache', %s, false)", (mode,))
    conn.execute("SET lakehouse.parquet_validation_ttl_sec=0; SET lakehouse.read_profile=on")


def scan(conn, barrier, query, expected, timed, same):
    proc = psutil.Process(conn.info.backend_pid)
    def cpu():
        if same:
            # Linux MAKE_PROCESS_CPUCLOCK(pid, CPUCLOCK_SCHED), all backend
            # threads. Avoid rounding a short scan to a whole /proc stat tick.
            return clock_gettime_ns((~proc.pid << 3) | 2) / 1e6
        t = proc.cpu_times()
        return (t.user + t.system) * 1000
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
        description = cur.description
    if timed:
        end_ns = perf_counter_ns()
        used = cpu() - before
    # Validate after the measured interval. NULLs have no total ordering
    # with integers. Preserve duplicate tuples and check the SQL types.
    if isinstance(expected[0], tuple):
        assert [column.type_code for column in description] == [BIGINT_OID] * len(expected[0])
        assert Counter(rows) == Counter(expected)
    else:
        assert sorted(row[0] for row in rows) == expected
    if not timed:
        return None
    return dict(start=start_ns, end=end_ns, first_ms=(first_ns-start_ns)/1e6,
                complete_ms=(end_ns-start_ns)/1e6, cpu_ms=round(used, 6) if same else round(used),
                rss=proc.memory_info().rss)


def series(host, clients, mode, layout, rnd, events, query, expected, timed, build, evidence, recorder):
    with ExitStack() as stack:
        connections = []
        controls = {}
        for _ in range(clients):
            conn = stack.enter_context(psycopg.connect(host=host, port=5432, user="postgres",
                                                       dbname="postgres", autocommit=True, options=""))
            configure_reader(conn, block_kb(layout))
            if mode != "baseline":
                setting = "full" if mode == "previous_full" else mode
                conn.execute("SELECT set_config('lakehouse.parquet_metadata_cache', %s, false)", (setting,))
            if build:
                conn.execute("SET lakehouse.parquet_validation_ttl_sec=0")
                settings = {"lakehouse.parquet_metadata_cache": mode,
                            "lakehouse.cache_max_bytes_kb": str(block_kb(layout)),
                            "lakehouse.parquet_validation_ttl_sec": "0",
                            "lakehouse.read_profile": "off"}
                assert dict(conn.execute("SELECT name, setting FROM pg_settings WHERE name=ANY(%s)",
                                         (list(settings),)).fetchall()) == settings
                controls = dict(build=build, block_kb=block_kb(layout), ttl_sec=0)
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
            offset = len(events)
            if recorder is not None:
                recorder.clear()
            barrier = Barrier(clients)
            jobs = [pool.submit(scan, conn, barrier, query, expected, measure, bool(build)) for conn in connections]
            samples = [job.result() for job in jobs]
            if recorder is not None and turn:
                recorder.check(clients)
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
            observed = events[offset:]
            counts = Counter(k for k, _ in observed)
            if build:
                counts.update(GET=0, HEAD=0, LIST=0)
            print(json.dumps(dict(layout=layout, mode=mode, clients=clients, round=rnd,
                                  turn=turn, diagnostic=diagnostic, rows=len(expected),
                                  load=os.getloadavg()[0], **timing, **controls, **evidence,
                                  counts=counts, probes=observed.count(("GET", 1)),
                                  bytes=sum(n for _, n in observed),
                                  work=[s.get("parquet_metadata") for s in stats],
                                  memory=[s.get("parquet_retention") for s in stats])), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    targets = parser.add_mutually_exclusive_group(required=True)
    targets.add_argument("--baseline", type=Path)
    targets.add_argument("--same-build", action="store_true",
                         help="compare four modes on one build, including bounded SF10 pressure")
    for arg in ("candidate", "source"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--rounds", type=int, choices=(1, 2, 3), default=3)
    parser.add_argument("--timed", action="store_true", help="requires an active benchmark reservation")
    parser.add_argument("--full-pair", action="store_true",
                        help="compare two full-mode builds on 5,464 small row groups")
    parser.add_argument("--broader", action="store_true",
                        help="use pinned SF10 sales and returns projections with --same-build")
    parser.add_argument("--cost", type=Path, help="reference-only cost receipt for timed --same-build")
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    if args.broader and not args.same_build:
        parser.error("--broader requires --same-build")
    if args.broader and args.timed and args.rounds != 3:
        parser.error("timed --broader comparison requires three rounds")
    if args.full_pair and args.same_build:
        parser.error("--full-pair not allowed with --same-build")
    if bool(args.cost) != (args.same_build and args.timed):
        parser.error("--cost is required only with --same-build --timed")
    # Only the shared workspace is measured. Never declare a priced rig.
    cost = RunCost(argparse.Namespace(aws_cost_profile=None, rig_shape=None,
                                      extra_running_seconds=0, stored_gib=None)) if args.cost else None
    try:
        run(args, cost)
    finally:
        if cost:
            with redirect_stdout(sys.stderr):
                report = cost.finish()
            args.cost.write_text(json.dumps(report) + "\n")


def run(args, cost):
    layouts, modes = (("dense",), FULL_PAIR) if args.full_pair else (LAYOUTS, MODES)
    if args.same_build:
        layouts, modes = SAME_LAYOUTS, SAME_MODES
    if args.broader:
        layouts = WORKLOADS
    first_build = None
    for layout in layouts:
        with ExitStack() as stack:
            directory = Path(stack.enter_context(TemporaryDirectory()))
            columns, evidence = "score bigint", {}
            if args.broader:
                metadata, objects, query, expected, pin, columns, source_hash = prepare(
                    args.source, directory, layout, embedded, ROOT)
                evidence = dict(source_sha256=source_hash, columns=len(expected[0]),
                                distinct_rows=len(set(expected)),
                                null_rows=sum(None in row for row in expected))
            else:
                metadata, objects, query, expected, pin = inputs(args.source, directory, layout)
            events = []
            catalog, origin = origins(metadata, objects, events)
            recorder = ProbeRecorder(origin, objects) if args.same_build else None
            endpoint = stack.enter_context(fixture.recorder(catalog))
            storage = stack.enter_context(fixture.recorder(recorder or origin))
            if args.baseline:
                base, _ = start(stack, args.baseline, endpoint, storage, pin)
            candidate, build = start(stack, args.candidate, endpoint, storage, pin,
                                     identify=args.same_build, columns=columns)
            if first_build is None:
                first_build = build
            assert build == first_build
            assert not events
            for clients in (1, 4):
                for rnd in range(args.rounds if args.timed else 1):
                    for mode in order(modes, rnd):
                        if cost:
                            start_ns = monotonic_ns()
                        status = "failed"
                        try:
                            series(base if mode in ("baseline", "previous_full") else candidate,
                                   clients, mode, layout, rnd, events, query, expected, args.timed, build,
                                   evidence, recorder)
                            status = "ok"
                        finally:
                            if cost:
                                counts = Counter(k for k, _ in events)
                                cost.record(start_ns, f"{layout}/{clients}/{rnd}", mode, "series", status,
                                            basis="proxy", get=counts["GET"], head=counts["HEAD"],
                                            listing=counts["LIST"])
                            events.clear()
        assert not events


if __name__ == "__main__":
    main()
