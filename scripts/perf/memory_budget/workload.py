"""One M2 cell. Run through matrix.py, inside run.py's private cluster."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import sys
from threading import Barrier
from time import perf_counter_ns

import psycopg2

from cgroup import Scope
import matrix

sys.path.insert(0, str(matrix.HERE.parent))
import instance_cache_probe as probe  # noqa: E402

SQL = {"full": probe.QUERY + "events", "limit": "SELECT score, label FROM events LIMIT 1"}


def sessions(stack, count, flag, scope):
    cursors = []
    for _ in range(count):
        conn = stack.enter_context(closing(psycopg2.connect(dbname=matrix.DB)))
        conn.autocommit = True
        cur = stack.enter_context(conn.cursor())
        probe.configure(cur, True)
        cur.execute("SET statement_timeout='60s'")
        cur.execute("SELECT current_setting('lakehouse.memory_budget'), "
                    "current_setting('lakehouse.instance_cache'), "
                    "pg_size_bytes(current_setting('lakehouse.instance_cache_memory_kb')), "
                    "pg_size_bytes(current_setting('lakehouse.memory_total_kb')), "
                    "current_setting('max_parallel_workers_per_gather')")
        if (cur.fetchone() != (flag, "on", 16 << 20, matrix.CAP_MIB << 20, "0") or
                str(conn.get_backend_pid()) not in (scope.dir / "cgroup.procs").read_text().split()):
            raise ValueError("wrong backend scope or admission mode")
        cursors.append(cur)
    return cursors


def wave(scope, control, pool, cursors, kind, size):
    barrier = Barrier(len(cursors), timeout=30)

    def query(cur):
        barrier.wait()
        start = perf_counter_ns()
        cur.execute(SQL[kind])
        rows = cur.fetchall()
        end = perf_counter_ns()
        matrix.verify_answer(kind, rows, size)
        return start, end

    control.execute("SELECT lakehouse.server_origin_stats_reset()")
    before = scope.sample()["cpu_usage_usec"]
    timings = list(pool.map(query, cursors))
    cpu = scope.sample()["cpu_usage_usec"] - before
    control.execute("SELECT row_to_json(o) FROM lakehouse.server_origin_stats() o")
    counters = control.fetchone()[0]
    elapsed = max(end for _, end in timings) - min(start for start, _ in timings)
    return dict(elapsed_us=elapsed // 1000, latencies_us=[(b - a) // 1000 for a, b in timings],
                cpu_usec=cpu, origin=counters,
                object_bytes=sum(counters[k] for k in ("whole_bytes", "range_bytes", "stream_bytes")),
                object_requests=sum(counters[k] for k in ("whole_gets", "range_gets", "stream_gets", "head_gets")))


def check_revocation(cur, denied, size):
    denied.add(".parquet")
    try:
        cur.execute(SQL["full"])
    except psycopg2.Error as error:
        if "denied" not in str(error).lower():
            raise
    else:
        raise ValueError("warm scan ignored revocation")
    finally:
        denied.clear()
    cur.execute(SQL["full"])
    matrix.verify_answer("full", cur.fetchall(), size)


def cache_snapshot(cursors, flag):
    stats = [probe.memory(cur) for cur in cursors]
    owner = stats[-1]["owner"]
    if not owner:
        raise ValueError("no active instance owner")
    ledger = owner.get("memory")
    if flag == "on":
        if (not ledger or ledger["total_bytes"] != matrix.CAP_MIB << 20 or ledger["debt_bytes"]
                or ledger["execution_bytes"] + ledger["retention_bytes"] > ledger["total_bytes"]):
            raise ValueError(f"unexpected budget state {ledger}")
    elif ledger is not None:
        raise ValueError("baseline has active admission")
    return dict(metadata_bytes=sum(s["metadata_store"]["charged"] for s in stats),
                metadata_copied_bytes=sum(s["metadata_store"]["copied_bytes"] for s in stats),
                owner_bytes=owner["charged"], ledger=ledger)


def main(corpus, count, warm_waves, flag):
    scope = Scope(os.environ["LH_MEMORY_SCOPE"])
    limits = matrix.verify_limits(scope.dir, matrix.CORES, matrix.MEMORY_MIB)

    def emit(**record):
        # Keep completed observations even when a later control raises.
        print(json.dumps(record), flush=True)

    emit(corpus_sha256=matrix.fingerprint(corpus), limits=limits)

    def reuse(directory, location, table_id, files, rows_per_file):
        if (directory != corpus or location != f"s3://warehouse/{matrix.DB}"
                or (files, rows_per_file) != (matrix.FILES, matrix.ROWS)):
            raise ValueError("parallel fixture changed")

    def control(cur, traffic, size, files, denied, objects, route, preconditions):
        def measure(phase, cursors):
            kind = "limit" if phase == "limit" else "full"
            emit(phase=phase, wave=wave(scope, cur, pool, cursors, kind, size))

        with ThreadPoolExecutor(max_workers=count) as pool:
            with ExitStack() as stack:
                clients = sessions(stack, count, flag, scope)
                measure("cold", clients)
                for _ in range(warm_waves):
                    measure("warm", clients)
                emit(warm_cache=cache_snapshot(clients, flag))
            with ExitStack() as stack:
                clients = sessions(stack, count, flag, scope)
                measure("reconnect", clients)
                emit(reconnect_cache=cache_snapshot(clients, flag))
                measure("limit", clients)
                check_revocation(clients[0], denied, size)
                emit(revocation_checked=True)

    probe.fixture.probe(matrix.DB, corpus, False, False, control=control, materialize=reuse)


if __name__ == "__main__":
    main(Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4])
