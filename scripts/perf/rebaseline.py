#!/usr/bin/env python3
"""Step-1 rebaseline (spec 21 §4, P1-review requirements).

One explicit transaction per query keeps its paired samples, resets and
counter reads on the same backend, including through a transaction pool.
Each sample records its backend PID and effective mode. The order alternates per
sample. Each sample records storage-operation counters, elapsed time,
and a duplicate-preserving result digest. Any disagreement within or
across cache modes fails the run. This exploratory runner does not
verify snapshot or package provenance against an independent oracle.
Reports median and range (min-max) per arm; percentile claims need
more samples.
"""

import json
import os
import statistics
import sys
import time

from pinned_receipt import DEFAULT_CACHE_KB, result_digest

QUERIES = {"q1": "query1.sql", "q9": "query9.sql", "q10": "query10.sql"}
ORIGIN_FIELDS = ("head_gets", "whole_gets", "whole_bytes", "range_gets",
                 "range_bytes", "stream_gets", "stream_bytes")


def verify_paired_results(query, samples):
    if {sample["mode"] for sample in samples} != {"off", "on"}:
        raise ValueError(f"{query}: expected both cache modes")
    if len({(sample["rows"], sample["digest"]) for sample in samples}) != 1:
        raise ValueError(f"{query}: result count or digest mismatch across samples")


def collect_samples(cur, query_sql, sample_count):
    measured = []
    cur.execute("BEGIN")
    try:
        cur.execute("SELECT lakehouse.version()")
        cur.execute("EXPLAIN (COSTS OFF) " + query_sql)
        plan_text = "\n".join(row[0] for row in cur.fetchall())
        for index in range(sample_count):
            for mode in (("off", "on") if index % 2 == 0 else ("on", "off")):
                capacity = DEFAULT_CACHE_KB if mode == "on" else 0
                cur.execute("SET LOCAL lakehouse.cache_max_bytes_kb = %s", (capacity,))
                cur.execute("SELECT pg_backend_pid(), setting::int FROM pg_settings "
                            "WHERE name = 'lakehouse.cache_max_bytes_kb'")
                effective = cur.fetchone()
                if not effective or effective[1] != capacity:
                    raise ValueError(f"expected cache {capacity} kB, observed {effective}")
                pid, effective_kb = effective
                cur.execute("SELECT lakehouse.origin_stats_reset()")
                start = time.perf_counter()
                cur.execute(query_sql)
                rows = cur.fetchall()
                elapsed = time.perf_counter() - start
                count, digest = result_digest(rows)
                cur.execute("SELECT " + ", ".join(ORIGIN_FIELDS) + " FROM lakehouse.origin_stats()")
                origin = dict(zip(ORIGIN_FIELDS, cur.fetchone()))
                measured.append({"mode": mode, "cache_max_bytes_kb": effective_kb,
                                 "backend_pid": pid, "run": index,
                                 "wall_s": elapsed, "digest": digest, "rows": count, "origin": origin})
        return plan_text, measured
    finally:
        cur.execute("ROLLBACK")


def main():
    import psycopg2

    dsn = os.environ.get("DSN", "dbname=smoke host=/tmp port=5595 user=vsingh")
    samples = int(os.environ.get("SAMPLES", "3"))
    if samples < 1:
        raise SystemExit("SAMPLES must be positive")
    qdir = os.environ.get("QUERY_DIR", "scripts/perf/tpcds/queries")
    which = sys.argv[1:] or list(QUERIES)

    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    extra = os.environ.get("EXTRA_SET")
    if extra:
        # per-arm extra GUC (e.g. "SET lakehouse.read_coalescing = on"),
        # asserted back so the receipt proves the effective state
        cur = conn.cursor()
        cur.execute(extra)
        guc, val = [p.strip() for p in extra.replace("SET ", "", 1).split("=", 1)]
        cur.execute(f"SHOW {guc}")
        shown = cur.fetchone()[0]
        assert shown == val.strip(), f"{guc}={shown}, expected {val}"
        print(f"arm setting: {extra}")
        cur.close()
    cur = conn.cursor()
    receipts = {"qualification": "exploratory", "arms": []}

    for q in which:
        with open(os.path.join(qdir, QUERIES[q])) as f:
            query_sql = f.read().rstrip().rstrip(";")

        plan_text, measured = collect_samples(cur, query_sql, samples)
        verify_paired_results(q, measured)
        pids = sorted({sample["backend_pid"] for sample in measured})
        if len(pids) != 1:
            raise SystemExit(f"{q}: backend changed mid-arm: {pids}")
        arm = {"query": q, "backend_pids": pids, "samples": measured, "plan_text": plan_text}

        for mode in ("off", "on"):
            walls = [s["wall_s"] for s in arm["samples"] if s["mode"] == mode]
            last = [s for s in arm["samples"] if s["mode"] == mode][-1]
            arm[f"{mode}_median_s"] = round(statistics.median(walls), 2)
            arm[f"{mode}_range_s"] = [min(walls), max(walls)]
            arm[f"{mode}_digest"] = last["digest"]
            arm[f"{mode}_origin"] = last["origin"]

        receipts["arms"].append(arm)
        print(f"{q}: off median={arm['off_median_s']}s "
              f"range={arm['off_range_s']} digest={arm['off_digest']} "
              f"origin={arm['off_origin']}")
        print(f"{q}: on  median={arm['on_median_s']}s "
              f"range={arm['on_range_s']} digest={arm['on_digest']} "
              f"origin={arm['on_origin']}")
        print(f"  plan: {plan_text.splitlines()[0][:120]}", flush=True)

    cur.execute("SELECT version()")
    receipts["engine"] = cur.fetchone()[0]
    with open("rebaseline-receipts.json", "w") as f:
        json.dump(receipts, f, indent=1)
    print("receipts: rebaseline-receipts.json")


if __name__ == "__main__":
    main()
