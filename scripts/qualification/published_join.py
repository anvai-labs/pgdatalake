"""Local relational controls on a private, explicitly pinned Parquet fixture."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
from dataclasses import dataclass, replace
from hashlib import sha256
from itertools import product
import json
from math import ceil
from pathlib import Path
import random
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter_ns, process_time_ns

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


MODES = ("serial", "engine", "alternate", "weighted")
STRATEGIES = ("ordinary", "fold", "maintained", "files")
SIZES = (40, 1, 35, 1, 20, 1, 5, 1)


@dataclass(frozen=True)
class File:
    path: Path
    digest: str
    rows: int
    deleted: int | None = None


@dataclass(frozen=True)
class Case:
    phase: str
    files: tuple
    keys: tuple
    policy: int
    expected: tuple


def write(root, name, rows):
    path = root / (name + ".parquet")
    keys, values = zip(*rows)
    table = pa.table({"k": pa.array(keys, pa.int64()), "v": pa.array(values, pa.int64())})
    pq.write_table(table, path, row_group_size=8192, compression="zstd")
    return File(path, sha256(path.read_bytes()).hexdigest(), len(rows))


def verify(cases):
    for f in set(f for case in cases for f in case.files):
        if sha256(f.path.read_bytes()).hexdigest() != f.digest:
            raise ValueError("file drift")


def oracle(rows, keys):
    # SQLite gets independently filtered generator rows, never partial states.
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE fact(k INTEGER, v INTEGER)")
        db.execute("CREATE TABLE dim(k INTEGER)")
        db.executemany("INSERT INTO fact VALUES (?,?)", rows)
        db.executemany("INSERT INTO dim VALUES (?)", ((k,) for k in keys))
        return db.execute("SELECT count(*),count(v),sum(v) FROM fact JOIN dim USING(k)").fetchone()


def fixture(root, shape, scale):
    def row(i):
        if shape == "unique":
            key = i
        elif shape == "hot":
            key = 7 if i % 10 else i
        elif shape == "repeated":
            key = i % 256
        else:
            raise ValueError(shape)
        return None if i % 97 == 0 else key, None if i % 23 == 0 else i % 101 - 50

    a = (*range(256), None, 7)
    b = (*range(0, 256, 2), None, 1, *([7] * 16))
    rows, files, cases = [], [], []
    offset = 0
    for n, units in enumerate(SIZES):
        rows.append([row(i) for i in range(offset, offset + units * scale)])
        files.append(write(root, str(n), rows[-1]))
        offset += units * scale

    def add(phase, keys=b, policy=1):
        answer = oracle((r for part in rows for r in part), keys)
        cases.append(Case(phase, tuple(files), keys, policy, answer))

    add("cold", a)
    add("warm", a)
    add("dimension")
    files[0] = replace(files[0], deleted=1)
    del rows[0][1]
    add("delete")
    rows[2][0] = (7, -500)
    files[2] = write(root, "rewrite", rows[2])
    add("rewrite")
    rows = [[r for part in rows for r in part]]
    files = [write(root, "compact", rows[0])]
    add("compact")
    add("policy", policy=2)
    return cases


def assign(files, mode):
    if mode not in MODES or len({f.path for f in files}) != len(files):
        raise ValueError("unknown strategy or duplicate input")
    if mode in ("serial", "engine"):
        return [files]
    if mode == "alternate":
        return [files[::2], files[1::2]]
    lanes, loads = [[], []], [0, 0]
    for f in sorted(files, key=lambda f: -f.rows):
        lane = int(loads[0] > loads[1])
        lanes[lane].append(f)
        loads[lane] += f.rows
    return lanes


def scan(files):
    paths = [str(f.path) for f in files if f.deleted is None]
    sql = ["SELECT k,v FROM read_parquet(?)"] if paths else []
    args = [paths] if paths else []
    for f in files:
        if f.deleted is not None:
            sql.append("SELECT k,v FROM read_parquet(?,file_row_number=true) WHERE file_row_number<>?")
            args.extend([str(f.path), f.deleted])
    return " UNION ALL ".join(sql), args


WEIGHTS = "SELECT k,count(*) AS w FROM unnest(?::BIGINT[]) d(k) GROUP BY k"
DIRECT = "SELECT count(*),count(v),sum(v) FROM ({}) f JOIN unnest(?::BIGINT[]) d(k) USING(k)"
FOLD = ("SELECT coalesce(sum(w),0)::BIGINT,coalesce(sum(w) FILTER (WHERE v IS NOT NULL),0)::BIGINT,"
        "sum(v::HUGEINT*w) FROM ({}) f JOIN (" + WEIGHTS + ") USING(k)")
REDUCE = ("SELECT coalesce(sum(n::HUGEINT*w),0)::BIGINT,coalesce(sum(valid::HUGEINT*w),0)::BIGINT,"
          "sum(total*w) FROM ({}) f JOIN (" + WEIGHTS + ") USING(k)")


class Lane:
    """One DuckDB instance. Retain only currently eligible tables."""

    def __init__(self, db, strategy):
        self.db = db
        self.strategy = strategy
        self.tables = {}
        self.serial = 0

    def run(self, files, keys, policy):
        groups = []
        if files and self.strategy in ("files", "maintained"):
            groups = [(policy, (f,)) for f in files] if self.strategy == "files" else [(policy, tuple(files))]
        for old in self.tables.keys() - set(groups):
            name, _ = self.tables.pop(old)
            self.db.execute(f"DROP TABLE {name}")
        scanned = builds = 0
        if not files:
            return (0, 0, None), 0, 0, 0
        if groups:
            for key in groups:
                if key not in self.tables:
                    source, args = scan(key[1])
                    self.serial += 1
                    name = f"state_{self.serial}"
                    count, = self.db.execute(
                        f"CREATE TEMP TABLE {name} AS SELECT k,count(*) AS n,count(v) AS valid,"
                        f"sum(v) AS total FROM ({source}) WHERE k IS NOT NULL GROUP BY k", args
                    ).fetchone()
                    self.tables[key] = name, count
                    scanned += len(key[1])
                    builds += 1
            source = " UNION ALL ".join(f"SELECT * FROM {self.tables[g][0]}" for g in groups)
            args, query = [], REDUCE
        else:
            scanned = len(files)
            source, args = scan(files)
            query = DIRECT if self.strategy == "ordinary" else FOLD
        answer = self.db.execute(query.format(source), [*args, list(keys)]).fetchone()
        return answer, scanned, builds, sum(n for _, n in self.tables.values())


def engine_count(mode, shared):
    lanes = 2 if mode in ("alternate", "weighted") else 1
    if mode not in MODES or (shared and lanes != 2):
        raise ValueError("invalid engine configuration")
    return 1 if shared else lanes


def connections(stack, mode, shared, scratch_mib, observe=None, *, scratch_root=None):
    """One private session per lane. Each independent engine owns one quota."""
    engines = engine_count(mode, shared)
    if scratch_mib not in (0, 256):
        raise ValueError("invalid engine configuration")

    def open_engine():
        config = {"threads": 2 if shared or mode == "engine" else 1,
                  "memory_limit": f"{128 // engines}MiB"}
        config["temp_directory"] = stack.enter_context(TemporaryDirectory(dir=scratch_root))
        owner = stack.enter_context(duckdb.connect(config=config))
        # In DuckDB 1.4.4 the connect option alone can report zero yet allow spill.
        owner.execute("SET max_temp_directory_size = ?", [f"{scratch_mib // engines}MiB"])
        if observe is not None:
            stack.enter_context(observe(owner, Path(config["temp_directory"])))
        return owner

    if shared:
        owner = open_engine()
        return [stack.enter_context(owner.cursor()) for _ in range(2)]
    return [open_engine() for _ in range(engines)]


class CapacityFailure(Exception):
    """The phase that failed before this cycle could produce a complete answer."""


def replay(cases, strategy, mode, *, shared=False, scratch_mib=0, observe=None, scratch_root=None):
    if strategy not in STRATEGIES:
        raise ValueError(strategy)
    results = []
    with ExitStack() as stack:
        engines = connections(stack, mode, shared, scratch_mib, observe, scratch_root=scratch_root)
        lanes = [Lane(db, strategy) for db in engines]
        count = len(lanes)
        pool = stack.enter_context(ThreadPoolExecutor(count)) if count > 1 else None
        for case in cases:
            cpu = process_time_ns()
            start = perf_counter_ns()
            parts = assign(case.files, mode)
            try:
                if pool:
                    futures = [pool.submit(lane.run, part, case.keys, case.policy)
                               for lane, part in zip(lanes, parts, strict=True)]
                    # A sibling's unexpected error must not disappear behind a refusal.
                    for job in futures:
                        error = job.exception()
                        if error is not None and not isinstance(error, duckdb.OutOfMemoryException):
                            raise error
                    partials = [job.result() for job in futures]
                else:
                    partials = [lanes[0].run(parts[0], case.keys, case.policy)]
            except duckdb.OutOfMemoryException as exc:
                raise CapacityFailure(case.phase) from exc
            answers, scans, builds, retained = zip(*partials)
            n, valid, total = zip(*answers)
            answer = sum(n), sum(valid), sum(v or 0 for v in total) if sum(valid) else None
            elapsed = perf_counter_ns() - start
            cpu_used = process_time_ns() - cpu
            if answer != case.expected:
                raise AssertionError((mode, strategy, case.phase, answer, case.expected))
            results.append(dict(phase=case.phase, answer=answer, wall_ns=elapsed, cpu_ns=cpu_used,
                                scanned_files=sum(scans), builds=sum(builds), retained_groups=sum(retained),
                                assigned_rows=[sum(f.rows for f in part) for part in parts]))
    return results


def median_range_ms(samples):
    """Median, minimum and maximum in ms: at most three rounds support no
    tail percentile (RULES §10)."""
    ordered = sorted(samples)
    return [round(value / 1e6, 3) for value in
            (ordered[ceil(len(samples) * 50 / 100) - 1], ordered[0], ordered[-1])]


def describe(cases):
    return [
        dict(phase=c.phase, policy=c.policy, keys=c.keys, expected=c.expected,
             files=[dict(name=f.path.name, sha256=f.digest, rows=f.rows,
                         bytes=f.path.stat().st_size, deleted=f.deleted) for f in c.files])
        for c in cases]


def pressure_arms():
    return list(product(("ordinary", "maintained", "files"), ("alternate", "weighted"),
                        (False, True), (0, 256)))


def measure(root, scale, rounds, *, pressure=False):
    """Keep the input sequence fixed, randomize strategy order within each round."""
    rng = random.Random(20261212)
    samples, inventory = [], {}
    shapes = ("unique",) if pressure else ("repeated", "hot", "unique")
    for shape in shapes:
        directory = root / shape
        directory.mkdir()
        cases = fixture(directory, shape, scale)
        verify(cases)
        inventory[shape] = describe(cases)
        if pressure:
            arms = pressure_arms()
        else:
            arms = list(product(STRATEGIES, MODES, (False,), (0,)))
        for iteration in range(rounds):
            rng.shuffle(arms)
            for strategy, mode, shared, scratch in arms:
                sample = dict(shape=shape, strategy=strategy, mode=mode, iteration=iteration)
                if pressure:
                    sample.update(shared=shared, scratch_mib=scratch, failed_phase=None)
                try:
                    results = replay(cases, strategy, mode, shared=shared, scratch_mib=scratch)
                except CapacityFailure as exc:
                    results = None
                    if pressure:
                        sample["failed_phase"] = str(exc)
                samples.append(dict(sample, results=results))
        verify(cases)
    return dict(duckdb=duckdb.__version__, pyarrow=pa.__version__, sqlite=sqlite3.sqlite_version,
                rounds=rounds, scale=scale, inventory=inventory, samples=samples)


def report(receipt):
    if "shared" in receipt["samples"][0]:
        print("strategy mode shared scratch_MiB complete attempted failed_phases")
        arms = {}
        for sample in receipt["samples"]:
            key = tuple(sample[k] for k in ("strategy", "mode", "shared", "scratch_mib"))
            arms.setdefault(key, Counter())[sample["failed_phase"]] += 1
        for key, counts in sorted(arms.items()):
            attempted = sum(counts.values())
            print(*key, counts.pop(None, 0), attempted, dict(counts))
        return
    print("shape strategy mode complete attempted cycle_median/min/max_ms cpu_median_ms warm_median_ms")
    for shape, strategy, mode in product(receipt["inventory"], STRATEGIES, MODES):
        rows = [s["results"] for s in receipt["samples"] if
                (s["shape"], s["strategy"], s["mode"]) == (shape, strategy, mode)]
        complete = [r for r in rows if r is not None]
        print(shape, strategy, mode, len(complete), len(rows), end=" ")
        if not complete:
            print("out of memory")
            continue
        print(median_range_ms([sum(x["wall_ns"] for x in r) for r in complete]),
              median_range_ms([sum(x["cpu_ns"] for x in r) for r in complete])[0],
              median_range_ms([r[1]["wall_ns"] for r in complete])[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--scale", type=int, default=2048)
    parser.add_argument("--rounds", type=int, default=3)  # RULES §10: at most three
    parser.add_argument("--pressure", action="store_true",
                        help="compare fixed and shared budgets for initially unique keys")
    args = parser.parse_args()
    if not 1 <= args.scale <= 8192 or not 1 <= args.rounds <= 3:
        parser.error("use scale 1..8192 and 1..3 rounds (RULES §10)")
    with TemporaryDirectory() as tmp:
        receipt = measure(Path(tmp), args.scale, args.rounds, pressure=args.pressure)
    with args.output.open("x") as output:
        json.dump(receipt, output)
    report(receipt)
