"""Measure local DuckDB scratch transfers and full replay after a capacity refusal."""
import argparse
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from contextlib import contextmanager
from functools import partial
import json
import multiprocessing
from pathlib import Path
import random
from shutil import rmtree
from tempfile import TemporaryDirectory, mkdtemp
from time import perf_counter_ns

import published_join as join


def transfers(events, scratch, sources, required=None):
    missing = set(sources if required is None else required)
    totals = dict(write_bytes=0, read_bytes=0, parquet_bytes=0)
    for event in events:
        op = event["op"]
        path = Path(event["path"])
        if path.parent != scratch and path not in sources:
            raise ValueError("unexpected file path")
        if op in ("OPEN", "CLOSE"):
            continue
        if path.parent == scratch and op in ("READ", "WRITE"):
            key = "read_bytes" if op == "READ" else "write_bytes"
        elif path in sources and op == "READ":
            key = "parquet_bytes"
        else:
            raise ValueError("unexpected file operation")
        size = event["bytes"]
        if not isinstance(size, str) or not size.isdecimal():
            raise ValueError("invalid transfer size")
        totals[key] += int(size)
        if key == "parquet_bytes" and int(size):
            missing.discard(path)
    if missing or (sources and not totals["parquet_bytes"]):
        raise ValueError("missing Parquet read evidence")
    return totals


@contextmanager
def observe(db, scratch, logs):
    # Preserve opening (lane) order even though ExitStack closes in reverse.
    events = []
    logs.append((scratch, events))
    db.execute("CALL enable_logging('FileSystem',level='trace')")
    try:
        yield
    finally:
        db.execute("CALL disable_logging()")
        rows = db.execute("SELECT message FROM duckdb_logs WHERE type='FileSystem'").fetchall()
        events.extend(json.loads(raw) for raw, in rows)


def owner_totals(logs, cases, mode, shared, failed):
    count = join.engine_count(mode, shared)
    if len(logs) != count:
        raise ValueError("missing engine log")
    required = [set() for _ in logs]
    allowed = [set() for _ in logs]
    for case in cases:
        parts = [case.files] if shared else join.assign(case.files, mode)
        for index, files in enumerate(parts):
            allowed[index].update(f.path for f in files)
            if case.phase != failed:
                required[index].update(f.path for f in files)
        if case.phase == failed:
            break
    if not any(allowed):
        raise ValueError("missing Parquet assignment")
    return [transfers(events, scratch, allowed[i], required[i])
            for i, (scratch, events) in enumerate(logs)]


def attempt(cases, strategy, mode, shared, scratch_mib, *, scratch_root=None):
    logs = []
    observer = partial(observe, logs=logs)
    failed = None
    try:
        results = join.replay(cases, strategy, mode, shared=shared, scratch_mib=scratch_mib,
                              observe=observer, scratch_root=scratch_root)
    except join.CapacityFailure as exc:
        failed = str(exc)
        results = None
    owners = owner_totals(logs, cases, mode, shared, failed)
    if scratch_mib == 0 and any(log["write_bytes"] or log["read_bytes"] for log in owners):
        raise ValueError("scratch activity under a zero limit")
    return dict(owners=owners, peak_rss_bytes=peak_rss(),
                results=results, failed_phase=failed)


def peak_rss():
    # Unlike getrusage after fork, this peak covers the current executable.
    hwm, = [line for line in Path("/proc/self/status").read_text().splitlines()
            if line.startswith("VmHWM:")]
    return int(hwm.split()[1]) * 1024


class WorkerDrainFailure(RuntimeError):
    """Exit could not be verified. Retain all job credit and scratch."""


class ScratchCleanupFailure(RuntimeError):
    """The coordinator cannot establish that this attempt released its disk."""


class _ObservedChild(multiprocessing.context.SpawnProcess):
    """A successful Future alone cannot prove the worker exited normally."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # One writer. The coordinator reads only after shutdown has joined it.
        self.returned = multiprocessing.get_context("spawn").RawValue("b", 0)

    def run(self):
        super().run()
        self.returned.value = 1


class _WorkerContext(multiprocessing.context.SpawnContext):
    """Retain the process handle without reaching inside the executor."""

    def __init__(self):
        self.children = []

    def Process(self, *args, **kwargs):
        child = _ObservedChild(*args, **kwargs)
        self.children.append(child)
        return child

    def drain(self):
        # Executor startup can fail between child creation and manager
        # thread launch. Only touch this pool's own process handles.
        for child in self.children:
            if child.pid is None:
                # An interrupted start can leave a live process before
                # Python publishes its handle. Never infer absence here.
                raise RuntimeError("unknown worker PID")
            if child.exitcode is None:
                child.kill()
            child.join()
            if child.exitcode is None:
                raise RuntimeError("unreaped worker")

    def check_exit(self):
        if len(self.children) != 1:
            raise BrokenProcessPool("expected exactly one worker")
        child, = self.children
        if child.exitcode != 0 or not child.returned.value:
            raise BrokenProcessPool("worker lost before normal shutdown")


@contextmanager
def worker():
    context = _WorkerContext()
    # No automatic directory finalizer while a child might still be alive.
    scratch = mkdtemp()
    try:
        with ProcessPoolExecutor(1, mp_context=context) as pool:
            yield pool, scratch
        context.check_exit()
    finally:
        try:
            context.drain()
        except BaseException as exc:
            raise WorkerDrainFailure("could not establish worker exit") from exc
        try:
            rmtree(scratch)
        except BaseException as exc:
            raise ScratchCleanupFailure("scratch cleanup failed") from exc


def isolated(*args):
    with worker() as (pool, root):
        return pool.submit(attempt, *args, scratch_root=root).result()


def cycle(cases, strategy, mode, shared, scratch_mib, *, peak_limit=None):
    if peak_limit is not None and (type(peak_limit) is not int or peak_limit <= 0):
        raise ValueError("invalid peak limit")
    attempts = []
    expected = [(c.phase, c.expected) for c in cases]
    for route in ([strategy] if strategy == "ordinary" else [strategy, "ordinary"]):
        start = perf_counter_ns()
        join.verify(cases)
        record = isolated(cases, route, mode, shared, scratch_mib)
        join.verify(cases)
        failed, results = record["failed_phase"], record["results"]
        if failed is None:
            if not results or [(r["phase"], r["answer"]) for r in results] != expected:
                raise ValueError("incomplete or incorrect result")
        elif failed not in {c.phase for c in cases} or results is not None:
            raise ValueError("invalid capacity refusal")
        if peak_limit is not None:
            peak = record["peak_rss_bytes"]
            if type(peak) is not int or peak <= 0:
                raise ValueError("invalid child peak")
            record = dict(record, overrun=peak > peak_limit, results=None if peak > peak_limit else results)
        attempts.append(dict(record, strategy=route, elapsed_ns=perf_counter_ns() - start))
        if failed is None or record.get("overrun"):
            break
    return attempts


def measure(root, scale, rounds):
    cases = join.fixture(root, "unique", scale)
    rng = random.Random(20261212)
    arms = join.pressure_arms()
    samples = []
    for iteration in range(rounds):
        rng.shuffle(arms)
        for strategy, mode, shared, scratch in arms:
            attempts = cycle(cases, strategy, mode, shared, scratch)
            samples.append(dict(iteration=iteration, mode=mode, shared=shared,
                                scratch_mib=scratch, attempts=attempts))
    return dict(duckdb=join.duckdb.__version__, pyarrow=join.pa.__version__,
                sqlite=join.sqlite3.sqlite_version, inventory=join.describe(cases),
                scale=scale, rounds=rounds, samples=samples)


def report(receipt):
    print(*(f"{k}={receipt[k]}" for k in ("duckdb", "pyarrow", "sqlite", "scale", "rounds")))
    print("round mode shared scratch_MiB attempt strategy failed_phase phases parquet_B "
          "scratch_read_B scratch_write_B peak_RSS_B elapsed_ms")
    for s in receipt["samples"]:
        for number, a in enumerate(s["attempts"], 1):
            print(s["iteration"], s["mode"], s["shared"], s["scratch_mib"], number,
                  a["strategy"], a["failed_phase"] or "-", len(a["results"] or []),
                  *(sum(owner[k] for owner in a["owners"])
                    for k in ("parquet_bytes", "read_bytes", "write_bytes")),
                  a["peak_rss_bytes"], round(a["elapsed_ns"] / 1e6, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--scale", type=int, default=8192)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.scale <= 8192 or not 1 <= args.rounds <= 3:
        parser.error("use scale 1..8192 and 1..3 rounds (RULES §10)")
    with TemporaryDirectory() as tmp:
        receipt = measure(Path(tmp), args.scale, args.rounds)
    with args.output.open("x") as output:
        json.dump(receipt, output)
    report(receipt)
