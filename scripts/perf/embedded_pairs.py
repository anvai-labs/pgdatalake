"""Paired Linux Python jobs on trusted local publications. See module 06f."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from time import monotonic_ns, process_time_ns

import aws_cost
import embedded_projection as projection


ARMS = ("reader", "duck")


def schedule():
    yield ARMS  # warm-up only
    for _ in range(3):
        yield ARMS
        yield ARMS[::-1]


def medians(expected, jobs):
    order = [(i, arm) for i, pair in enumerate(schedule()) for arm in pair]
    if [(j["pair"], j["arm"]) for j in jobs] != order:
        raise ValueError("incomplete or reordered pairs")
    for j in jobs:
        if ("error" in j or not expected["rows"] or j["result"] != expected
                or not j["first_ns"] or j["batches"] < 1
                or not 0 < j["first_ns"] <= j["scan_ns"] <= j["job_ns"]
                or not 0 <= j["sink_ns"] <= j["scan_ns"]):
            raise ValueError("failed or mismatched sample")
    return {arm: {k: median(j[k] for j in jobs if j["pair"] and j["arm"] == arm)
                  for k in ("scan_ns", "job_ns", "first_ns", "sink_ns")}
            for arm in ARMS}


def measure(pin, cell, run):
    cell["oracle"] = run("oracle", pin, None)
    expected = cell["oracle"]["result"]
    jobs = cell["jobs"] = []
    for i, pair in enumerate(schedule()):
        for arm in pair:
            entry = dict(pair=i, arm=arm)
            jobs.append(entry)
            start = monotonic_ns()
            try:
                entry.update(run(arm, pin, cell["oracle"]["field_id"]))
                entry["job_ns"] = monotonic_ns() - start
                if not expected["rows"] or entry["result"] != expected:
                    raise ValueError("unequal histogram")
            except Exception as exc:
                entry.update(error=type(exc).__name__, job_ns=monotonic_ns() - start)
                raise
    cell["medians"] = medians(expected, jobs)


def cost(elapsed, profile=aws_cost.DEFAULT):
    # No allocation to individual arms. The launch covers all controller work.
    report = aws_cost.estimate(elapsed, [], profile=profile)
    report.update(scope="reference host only, local files, S3 and spill unmetered",
                  route="local filesystem", s3_requests_usd=None)
    return report


def physical_bytes():
    lines = Path("/proc/self/io").read_text().splitlines()
    return {k: int(v) for k, v in (line.split(": ") for line in lines)
            if k in ("read_bytes", "write_bytes")}


def installed():
    # Keep artifact hashing and extension inventory outside both measured jobs.
    import _duckdb
    import duckdb
    from pgdatalake_embedded import _native

    with duckdb.connect(config={"threads": 1, "autoinstall_known_extensions": False}) as db:
        db.execute("LOAD iceberg")
        extensions = db.execute(
            "SELECT extension_name, install_path, extension_version "
            "FROM duckdb_extensions() WHERE loaded AND extension_name IN ('avro','iceberg')"
        ).fetchall()
    if {name for name, _, _ in extensions} != {"avro", "iceberg"}:
        raise ValueError("expected preinstalled DuckDB Iceberg and Avro")
    return dict(reader_sha256=projection.file_digest(Path(_native.__file__)),
                duckdb_sha256=projection.file_digest(Path(_duckdb.__file__)),
                duckdb=duckdb.__version__,
                extensions={name: dict(version=v, sha256=projection.file_digest(Path(path)))
                            for name, path, v in extensions})


class BatchWindow:
    """Copy at most one narrow window so tiny slices never pin Reader batches."""

    def __init__(self, rows, receive):
        if rows < 1:
            raise ValueError("expected a positive window")
        self.rows = rows
        self.receive = receive
        self.parts = []
        self.pending = 0

    def push(self, batch):
        import pyarrow as pa

        if batch.num_columns != 1 or batch.column(0).type != pa.int64():
            raise ValueError("expected one signed int64 column")
        values = batch.column(0)
        offset = 0
        while offset < len(values):
            take = min(self.rows - self.pending, len(values) - offset)
            self.parts.append(pa.concat_arrays([values.slice(offset, take)]))
            self.pending += take
            offset += take
            if self.pending == self.rows:
                self.finish()

    def finish(self):
        import pyarrow as pa

        if self.pending:
            block = pa.concat_arrays(self.parts)
            self.parts.clear()
            self.pending = 0
            self.receive(pa.record_batch([block], names=[projection.COLUMN]))


def worker(arm, pin, field_id, window_rows, decode_batch_rows):
    if arm == "installed":
        return installed()
    import pyarrow as pa
    import pyarrow.compute

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    projection.check_pin(pin)
    if arm == "oracle":
        import pyiceberg
        field, counts = projection.oracle(pin)
        return dict(field_id=field, result=projection.summary(counts),
                    pyiceberg=pyiceberg.__version__, pyarrow=pa.__version__)
    if arm == "reader":
        import pgdatalake_embedded
    else:
        import duckdb

    stats = dict(first_ns=None, sink_ns=0, batches=0)

    def sink(stream):
        def drain(receive):
            window = BatchWindow(window_rows, receive) if window_rows else None

            def consume(batch):
                arrived = monotonic_ns()
                if batch.num_rows and stats["first_ns"] is None:
                    stats["first_ns"] = arrived - start
                if window:
                    window.push(batch)
                else:
                    receive(batch)
                stats["sink_ns"] += monotonic_ns() - arrived
                stats["batches"] += 1
            stream(consume)
            if window:
                tail = monotonic_ns()
                window.finish()
                stats["sink_ns"] += monotonic_ns() - tail
        return projection.collect(drain)

    before = physical_bytes()
    cpu = process_time_ns()
    start = monotonic_ns()
    if arm == "reader":
        counts = projection.embedded(pin, field_id, sink, decode_batch_rows=decode_batch_rows)
    else:
        counts = projection.duck(pin, sink)
    stats["scan_ns"] = monotonic_ns() - start
    stats["cpu_ns"] = process_time_ns() - cpu
    stats.update({k: v - before[k] for k, v in physical_bytes().items()})
    status = Path("/proc/self/status").read_text().splitlines()
    peak = next(int(s.split()[1]) for s in status if s.startswith("VmHWM:"))
    return dict(stats, result=projection.summary(counts), peak_rss_kib=peak)


def launch(arm, pin, field, *, window_rows=0, decode_batch_rows=None):
    proc = subprocess.run([sys.executable, __file__, "--worker", arm], text=True,
                          input=json.dumps([pin, field, window_rows, decode_batch_rows]), stdout=subprocess.PIPE,
                          timeout=180, check=True)
    data = json.loads(proc.stdout)
    if data.pop("affinity") != sorted(os.sched_getaffinity(0)):
        raise ValueError("child CPU affinity changed")
    return data


def trial(bindings, report, window_rows, decode_batch_rows):
    affinity = sorted(os.sched_getaffinity(0))
    report.update(window_rows=window_rows, decode_batch_rows=decode_batch_rows,
                  cpu=affinity[-1], available_cpus=len(affinity),
                  host_memory_kib=int(Path("/proc/meminfo").read_text().split()[1]),
                  python=sys.version.split()[0], column=projection.COLUMN,
                  cache="OS page cache uncontrolled after oracle and warm-up", cells=[])
    os.sched_setaffinity(0, {report["cpu"]})
    os.environ.update(OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    report["installed"] = launch("installed", None, None)
    for path in bindings:
        pin = json.loads(path.read_bytes())["store_sales"]
        projection.check_pin(pin)
        cell = {k: pin[k] for k in ("table_uuid", "snapshot_id", "schema_id", "metadata_sha256")}
        report["cells"].append(cell)
        measure(pin, cell, lambda *args: launch(
            *args, window_rows=window_rows, decode_batch_rows=decode_batch_rows))
        projection.check_pin(pin)
    if report["installed"] != launch("installed", None, None):
        raise ValueError("installed binaries changed")


def table_rows(records, order=("pairs", "window", "native", "both", "million", "large")):
    """Recompute the report from the original samples in experiment order."""
    for name in order:
        run = records[name]
        if not run["complete"]:
            raise ValueError("incomplete invocation")
        for scale, cell in zip((1, 10), run["cells"], strict=True):
            jobs = cell["jobs"]
            if cell["medians"] != medians(cell["oracle"]["result"], jobs):
                raise ValueError("reported medians differ")
            for arm in ARMS:
                measured = [j for j in jobs if j["arm"] == arm and j["pair"]]
                batches = median(j["batches"] for j in measured)
                rss = median(j["peak_rss_kib"] for j in measured) / 1024
                times = " | ".join(f"{cell['medians'][arm][k] / 1e6:.1f}" for k in
                                   ("first_ns", "sink_ns", "scan_ns", "job_ns"))
                yield f"| {scale} | {name} | {arm} | {batches:.0f} | {times} | {rss:.1f} |"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindings", type=Path, nargs="+")
    parser.add_argument("--window-rows", type=int, choices=(0, 65536, 1000000), default=0)
    parser.add_argument("--decode-batch-rows", type=int,
                        help="physical pull request for the embedded reader only (default: shared policy)")
    args = parser.parse_args()
    start = monotonic_ns()
    report = dict(utc=datetime.now(timezone.utc).isoformat(), complete=False)
    try:
        trial(args.bindings, report, args.window_rows, args.decode_batch_rows)
        report["complete"] = True
    except Exception as exc:
        report["error"] = type(exc).__name__
        for cell in report.get("cells", []):
            cell.pop("medians", None)
        raise
    finally:
        report["cost"] = cost(monotonic_ns() - start)
        print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        result = worker(sys.argv[2], *json.load(sys.stdin))
        print(json.dumps(dict(result, affinity=sorted(os.sched_getaffinity(0)))))
    else:
        main()
