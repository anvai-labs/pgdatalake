"""Run paired M2 admission trials on the same immutable loopback fixture."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

HERE = Path(__file__).resolve().parent
FILES, ROWS = 12, 40000
CORES, MEMORY_MIB, CAP_MIB = 4, 1024, 64
DB = "postgres"


def schedule(clients, repetitions):
    for trial in range(1, repetitions + 1):
        for count in clients:
            for arm in (("baseline", "budget") if trial % 2 else ("budget", "baseline")):
                yield trial, count, arm


def summarize(waves, slo_us):
    def total(key):
        return sum(w[key] for w in waves)

    samples = sorted(x for wave in waves for x in wave["latencies_us"])
    n = len(samples)
    return {
        "queries": n, "within_slo": sum(x <= slo_us for x in samples),
        "p50_us": samples[math.ceil(n * 50 / 100) - 1],
        # RULES §10: tail percentiles of these load observations only from
        # 100 or more; fewer leave them unreported.
        **{f"p{p}_us": samples[math.ceil(n * p / 100) - 1] if n >= 100 else None for p in (95, 99)},
        "queries_per_second": round(n * 1e6 / total("elapsed_us"), 3),
        "cpu_us_per_query": total("cpu_usec") / n,
        "object_bytes_per_query": total("object_bytes") / n,
        "object_requests_per_query": total("object_requests") / n,
    }


def verify_answer(kind, rows, size):
    if kind == "full" and rows == [(size, size * (size - 1) // 2, 3)]:
        return
    if kind == "limit" and len(rows) == 1:
        score, label = rows[0]
        if isinstance(score, int) and 0 <= score < size and label == f"g{score // (size // FILES) % 3}":
            return
    raise ValueError(f"wrong answer for {kind}: {rows!r}")


def verify_limits(root, cores, mib):
    limits = {key: (root / key).read_text().strip()
              for key in ("cpu.max", "memory.max", "memory.swap.max")}
    cpu = limits["cpu.max"].split()
    if not (len(cpu) == 2 and all(x.isdigit() for x in cpu) and int(cpu[1]) > 0
            and int(cpu[0]) == cores * int(cpu[1])
            and limits["memory.max"] == str(mib << 20) and limits["memory.swap.max"] == "0"):
        raise ValueError(f"unexpected scope limits: {limits}")
    return limits


def fingerprint(directory):
    digest = hashlib.sha256()
    for path in sorted(directory.iterdir()):
        digest.update(path.name.encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def build_identity(pg):
    pkglib = subprocess.check_output([str(pg / "bin/pg_config"), "--pkglibdir"], text=True).strip()
    return {path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in (pg / "bin/postgres", Path(pkglib) / "lakehouse.so")}


def validate_cell(data, count, warm_waves):
    expected = {"cold": 1, "warm": warm_waves, "reconnect": 1, "limit": 1}
    actual = {name: len(waves) for name, waves in data["waves"].items()}
    if actual != expected or not data["revocation_checked"] or any(
            len(w["latencies_us"]) != count for waves in data["waves"].values() for w in waves):
        raise ValueError("incomplete or unverified cell")


def run_cell(args, corpus, trial, count, arm):
    path = args.output / f"{trial}-{count}-{arm}.json"
    flag = "on" if arm == "budget" else "off"
    env = os.environ.copy()
    # Use the installed psql and the cluster's GUCs in both arms.
    env.pop("PSQL", None)
    env.pop("PGOPTIONS", None)
    started = time.monotonic()
    result = subprocess.run([
        sys.executable, str(HERE / "run.py"), "--pg", str(args.pg),
        "--label", f"m2-{uuid4().hex[:12]}", "--output", str(path),
        "--cpu-cores", str(CORES), "--memory-mib", str(MEMORY_MIB),
        "--set", "lakehouse.instance_cache_memory_kb=16MB",
        "--set", f"lakehouse.memory_total_kb={CAP_MIB}MB",
        "--set", f"lakehouse.memory_budget={flag}", "--",
        sys.executable, str(HERE / "workload.py"), str(corpus), str(count),
        str(args.warm_waves), flag], env=env)
    seconds = round(time.monotonic() - started, 3)
    with (args.output / "launches.jsonl").open("a") as log:
        print(json.dumps(dict(trial=trial, clients=count, arm=arm,
                              launch_seconds=seconds, returncode=result.returncode)), file=log)
    if result.returncode:
        err = path.with_suffix(".stderr")
        raise RuntimeError(f"failed trial {path}\n" + (err.read_text()[-3000:] if err.exists() else ""))
    raw = json.loads(path.read_text())
    cg = raw["cg_summary"]
    if not raw["stopped"] or cg["events"]["oom"] or cg["events"]["oom_kill"] or cg["memory_peak"] <= 0:
        raise RuntimeError(f"invalid scope receipt {path}")
    data = {"waves": {}}
    with path.with_suffix(".stdout").open() as stream:
        for line in stream:
            record = json.loads(line)
            if "wave" in record:
                data["waves"].setdefault(record["phase"], []).append(record["wave"])
            elif "settings" not in record:  # the fixture's raw configuration
                data.update(record)
    for key in ("warm_cache", "reconnect_cache", "limits", "corpus_sha256"):
        if key not in data:
            raise ValueError(f"missing {key} in {path}")
    validate_cell(data, count, args.warm_waves)
    phases = {key: summarize(waves, args.slo_ms * 1000) for key, waves in data.pop("waves").items()}
    return dict(trial=trial, clients=count, arm=arm, launch_seconds=seconds,
                peak_bytes=cg["memory_peak"], phases=phases, **data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--clients", nargs="+", type=int, default=[1, 4, 8, 16])
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument("--warm-waves", type=int, default=3)
    parser.add_argument("--slo-ms", type=int, default=1000)
    args = parser.parse_args()
    counts = [*args.clients, args.repetitions, args.warm_waves, args.slo_ms]
    if min(counts) <= 0 or len(set(args.clients)) != len(args.clients):
        parser.error("use positive counts and distinct client levels")
    args.output.mkdir(parents=True, exist_ok=False)
    sys.path.insert(0, str(HERE.parent))
    from parallel_window_probe import fixture

    corpus = args.output / "corpus"
    corpus.mkdir()
    fixture.analyze.materialize(corpus, f"s3://warehouse/{DB}", uuid4(), FILES, ROWS)
    meta = json.loads((corpus / "metadata.json").read_text())
    identity = fingerprint(corpus)
    binaries = build_identity(args.pg)
    cells = []
    for case in schedule(args.clients, args.repetitions):
        print("Running", *case, flush=True)
        cell = run_cell(args, corpus, *case)
        if cell.pop("corpus_sha256") != identity or fingerprint(corpus) != identity:
            raise ValueError("fixture changed during experiment")
        if build_identity(args.pg) != binaries:
            raise ValueError("installation changed during experiment")
        cells.append(cell)
    report = dict(build_sha256=binaries, corpus_sha256=identity, table_uuid=meta["table-uuid"],
                  snapshot=meta["current-snapshot-id"], files=FILES, rows_per_file=ROWS,
                  slo_ms=args.slo_ms, budget_mib=CAP_MIB, cells=cells)
    pending = args.output / "summary.tmp"
    pending.write_text(json.dumps(report, indent=2) + "\n")
    pending.replace(args.output / "summary.json")


if __name__ == "__main__":
    main()
