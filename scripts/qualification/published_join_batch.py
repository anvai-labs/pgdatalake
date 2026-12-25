"""Compare process lifetimes for one bounded, trusted Linux qualification job."""
import argparse
from concurrent.futures import CancelledError
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import random
import sys
from tempfile import TemporaryDirectory
from threading import Event
from time import perf_counter_ns

import _duckdb

import published_join as join
import published_join_admission as host
import published_join_resources as resources


PRIVATE = 384 * host.MIB
SCRATCH_MIB = 256


def fingerprint():
    digest = sha256(b"join-batch-v1")
    for path in (sys.executable, _duckdb.__file__, __file__, join.__file__,
                 resources.__file__, host.__file__):
        with Path(path).open("rb") as stream:
            digest.update(file_digest(stream, "sha256").digest())
    return digest.digest()


def identify():
    return os.getpid(), fingerprint()


def execute(index, case, mode, root):
    record = resources.attempt([case], "files", mode, False, SCRATCH_MIB, scratch_root=root)
    return dict(record, pid=os.getpid(), index=index)


def checked(record, pid, index, case):
    peak = record["peak_rss_bytes"]
    if type(peak) is not int or not 0 < peak <= PRIVATE:
        raise ValueError("invalid or excessive child peak")
    results = record["results"]
    if (type(record["pid"]) is not int or record["pid"] != pid
            or type(record["index"]) is not int or record["index"] != index
            or record["failed_phase"] is not None or not results or len(results) != 1):
        raise ValueError("stale or incomplete assignment")
    reply, = results
    answer = reply["answer"]
    if (reply["phase"] != case.phase or answer != case.expected
            or any(type(a) is not type(b) for a, b in zip(answer, case.expected, strict=True))):
        raise ValueError("incorrect SQL result")


def run(budget, cases, mode, reuse, approved, authorize, cancel):
    """Return a complete batch only after worker exit. No automatic retries."""
    if (type(cases) is not tuple or not 1 <= len(cases) <= 8
            or len({c.policy for c in cases}) != 1 or mode not in join.MODES
            or type(reuse) is not bool or type(approved) is not bytes or len(approved) != 32):
        raise ValueError("invalid local batch")

    def guard():
        if cancel.is_set():
            raise CancelledError
        if authorize(cases) is not True:
            raise PermissionError("batch denied")
        if cancel.is_set():
            raise CancelledError

    starts, records = [], []
    start = perf_counter_ns()
    with budget.job(PRIVATE, SCRATCH_MIB * host.MIB):
        width = len(cases) if reuse else 1
        for first in range(0, len(cases), width):
            guard()
            opened = perf_counter_ns()
            with resources.worker() as (pool, root):
                pid, actual = pool.submit(identify).result()
                if actual != approved:
                    raise PermissionError("worker fingerprint mismatch")
                starts.append(perf_counter_ns() - opened)
                for index in range(first, first + width):
                    case = cases[index]
                    before = perf_counter_ns()
                    guard()
                    join.verify([case])
                    guard()
                    record = pool.submit(execute, index, case, mode, root).result()
                    checked(record, pid, index, case)
                    if any(Path(root).iterdir()):
                        raise ValueError("worker retained scratch")
                    guard()
                    join.verify([case])
                    records.append(dict(record, elapsed_ns=perf_counter_ns() - before))
        guard()
        join.verify(cases)
        guard()
    guard()  # Recheck after waiting for the reservation lock.
    return dict(starts_ns=starts, records=records, elapsed_ns=perf_counter_ns() - start)


def measure(root, rounds):
    common = host.Backing(512 * host.MIB)
    drain = 64 * host.MIB
    budget = host.Budget(common.capacity + drain + PRIVATE, drain, SCRATCH_MIB * host.MIB, 1)
    samples = []
    with budget.retain(common):
        cases = join.fixture(root, "repeated", 2048)
        work = (cases[0], *cases[2:5])
        approved = fingerprint()
        rng = random.Random(20261215)
        arms = [(mode, reuse) for mode in ("serial", "alternate", "weighted") for reuse in (False, True)]
        for block in range(rounds):
            rng.shuffle(arms)
            for mode, reuse in arms:
                if resources.peak_rss() > common.capacity:
                    raise ValueError("coordinator allowance exceeded before launch")
                sample = run(budget, work, mode, reuse, approved, lambda req: req == work, Event())
                if resources.peak_rss() > common.capacity or budget.usage() != (common.capacity, 0, 0):
                    raise ValueError("coordinator overrun or outstanding reservation")
                samples.append(dict(block=block, mode=mode, reuse=reuse, **sample))
        inventory = join.describe(work)
    return dict(duckdb=join.duckdb.__version__, pyarrow=join.pa.__version__,
                sqlite=join.sqlite3.sqlite_version, python=sys.version.split()[0],
                worker=approved.hex(), inventory=inventory, samples=samples)


def report(receipt):
    print(*(f"{k}={receipt[k]}" for k in ("python", "duckdb", "pyarrow", "sqlite", "worker")))
    print("block mode reuse starts batch_ms startup_ms phase_ms peak_B parquet_B scratch_read_B scratch_write_B")
    for sample in receipt["samples"]:
        records = sample["records"]
        owners = [owner for r in records for owner in r["owners"]]
        print(sample["block"], sample["mode"], int(sample["reuse"]), len(sample["starts_ns"]),
              round(sample["elapsed_ns"] / 1e6, 3), round(sum(sample["starts_ns"]) / 1e6, 3),
              round(sum(r["results"][0]["wall_ns"] for r in records) / 1e6, 3),
              max(r["peak_rss_bytes"] for r in records),
              *(sum(o[k] for o in owners) for k in ("parquet_bytes", "read_bytes", "write_bytes")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, default=3)  # RULES §10: at most three
    args = parser.parse_args()
    if not 1 <= args.rounds <= 3:
        parser.error("use 1..3 rounds (RULES §10)")
    with TemporaryDirectory() as tmp:
        receipt = measure(Path(tmp), args.rounds)
    with args.output.open("x") as output:
        json.dump(receipt, output)
    report(receipt)
