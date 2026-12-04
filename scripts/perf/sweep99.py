#!/usr/bin/env python3
"""SF1 qualification sweep: all TPC-DS queries, parallel workers.

Per query: origin reset, EXPLAIN (plan+total cost), timed run
(per-query timeout), digest, origin snapshot, status. One live
backend per WORKER (counters are per-backend). Shards are disjoint
so workers don't share backends.
"""
import json
import os
from pathlib import Path
import re
import statistics
import time

from pinned_receipt import result_digest

QDIR = os.environ.get("QUERY_DIR", Path(__file__).resolve().parent / "tpcds/queries99")
DSN = os.environ.get("DSN", "dbname=smoke host=/tmp port=5595 user=vsingh")
SHARD = int(os.environ.get("SHARD", "0"))
NWORKERS = int(os.environ.get("NWORKERS", "3"))
SAMPLES = int(os.environ.get("SAMPLES", "1"))
CAP = int(os.environ.get("CAP", "900"))
RECEIPT_DIR = Path(os.environ.get("SWEEP_RECEIPT_DIR", "/tmp"))
DIGEST_FORMAT = "sha256-sorted-row-json-v1"


def query_files(directory):
    queries = []
    for path in Path(directory).iterdir():
        match = re.fullmatch(r"query([0-9]+)\.sql", path.name)
        if match is None or not path.is_file():
            continue
        number = match[1]
        if number.startswith("0"):
            raise ValueError(f"Invalid query filename {path.name}; use query<N>.sql with a positive ID")
        queries.append((int(number), path))
    if not queries:
        raise ValueError(f"No query<N>.sql files in {directory}")
    return sorted(queries)


def summarize(record):
    digests = {sample["digest"] for sample in record["runs"]}
    if len(digests) != 1:
        record["status"] = "RESULT_MISMATCH"
        return
    record["digest"] = digests.pop()
    walls = [sample["wall_s"] for sample in record["runs"]]
    record["p50"] = statistics.median(walls)
    record["range"] = [min(walls), max(walls)]


def main():
    import psycopg2

    if not 0 <= SHARD < NWORKERS or SAMPLES < 1 or CAP < 1:
        raise ValueError("Set 0 <= SHARD < NWORKERS and positive SAMPLES and CAP")
    RECEIPT_DIR.mkdir(parents=True, exist_ok=True)
    queries = query_files(QDIR)
    shard = [q for i, q in enumerate(queries) if i % NWORKERS == SHARD]
    conn = psycopg2.connect(DSN)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT pg_backend_pid()")
    pid = cur.fetchone()[0]
    # hard cap per query: psycopg2 execute() has no timeout; the server-side
    # statement_timeout is the only reliable bound (CAP was previously defined
    # but never applied — workers blocked unbounded on heavy queries)
    timeout_ms = CAP * 1000
    cur.execute("SET statement_timeout = %s", (timeout_ms,))
    out = {"worker": SHARD, "backend_pid": pid, "digest_format": DIGEST_FORMAT, "queries": {}}
    print(f"worker {SHARD}: pid {pid}, {len(shard)} queries", flush=True)
    for number, path in shard:
        n = str(number)
        sql = path.read_text().strip().rstrip(";")
        rec = {"status": "ok", "runs": [], "digest": None}
        try:
            cur.execute("EXPLAIN (COSTS ON, SETTINGS ON) " + sql)
            plan = [line for (line,) in cur.fetchall()]
            rec["plan"] = plan
            rec["plan_cost"] = plan[0].split("cost=")[1].split(" rows")[0] if plan else "?"
            rec["plan_top"] = plan[0].split("->")[0].strip()[:60] if plan else "?"
        except Exception as e:
            rec["status"] = f"EXPLAIN_FAIL: {str(e)[:120]}"
            out["queries"][n] = rec
            print(f"{n}: {rec['status']}", flush=True)
            continue
        cur.execute("SELECT lakehouse.origin_stats_reset()")
        for i in range(SAMPLES):
            try:
                t0 = time.perf_counter()
                cur.execute(sql)
                rows = cur.fetchall()
                wall = time.perf_counter() - t0
                count, digest = result_digest(rows)
                rec["runs"].append({"wall_s": round(wall, 2), "rows": count, "digest": digest})
            except Exception as e:
                rec["status"] = f"RUN_FAIL({i}): {str(e)[:150]}"
                break
        if rec["status"] == "ok":
            summarize(rec)
        cur.execute("SELECT head_gets, whole_gets, whole_bytes, range_gets, range_bytes "
                    "FROM lakehouse.origin_stats()")
        rec["origin"] = dict(zip(("head", "whole_get", "whole_bytes", "range_get", "range_bytes"),
                                 cur.fetchone()))
        out["queries"][n] = rec
        print(f"{n}: {rec['status']} p50={rec.get('p50', '-')} "
              f"digest={rec.get('digest', '-')} origin={rec['origin']}", flush=True)
    output = RECEIPT_DIR / f"sweep99-v2-worker{SHARD}.json"
    with output.open("w") as receipt:
        json.dump(out, receipt, indent=1)
    print(f"worker {SHARD} done: {output}", flush=True)
    return int(any(query["status"] != "ok" for query in out["queries"].values()))


if __name__ == "__main__":
    raise SystemExit(main())
