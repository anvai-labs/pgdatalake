#!/usr/bin/env python3
"""Step-1 rebaseline (spec 21 §4, P1-review requirements).

One LIVE connection per experimental arm: the block cache and the
storage-operation counters are per-backend, so every sample, reset and
counter read runs on the same backend, whose pg_backend_pid() is
recorded per sample. Arms are paired cache-on/off, alternating per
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

from pinned_receipt import result_digest

QUERIES = {"q1": "query1.sql", "q9": "query9.sql", "q10": "query10.sql"}
ORIGIN_FIELDS = ("head_gets", "whole_gets", "whole_bytes", "range_gets",
                 "range_bytes", "stream_gets", "stream_bytes")


def verify_paired_results(query, samples):
    if {sample["mode"] for sample in samples} != {"off", "on"}:
        raise ValueError(f"{query}: expected both cache modes")
    if len({(sample["rows"], sample["digest"]) for sample in samples}) != 1:
        raise ValueError(f"{query}: result count or digest mismatch across samples")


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
    cur = conn.cursor()
    receipts = {"qualification": "exploratory", "arms": []}

    for q in which:
        with open(os.path.join(qdir, QUERIES[q])) as f:
            query_sql = f.read().rstrip().rstrip(";")

        cur.execute("EXPLAIN (COSTS OFF) " + query_sql)
        plan_text = "\n".join(r[0] for r in cur.fetchall())

        arm = {"query": q, "backend_pids": set(), "samples": [],
               "plan_text": plan_text}
        cur.execute("SELECT lakehouse.origin_stats_reset()")
        for i in range(samples):
            for mode in (("off", "on") if i % 2 == 0 else ("on", "off")):
                cur.execute("SET lakehouse.cache_enabled = %s", (mode,))
                cur.execute("SELECT lakehouse.origin_stats_reset()")
                cur.execute("SELECT pg_backend_pid()")
                pid = cur.fetchone()[0]
                arm["backend_pids"].add(pid)

                t0 = time.perf_counter()
                cur.execute(query_sql)
                rows = cur.fetchall()
                wall = time.perf_counter() - t0
                count, digest = result_digest(rows)
                arm["samples"].append({"mode": mode, "run": i,
                                       "wall_s": wall,
                                       "digest": digest,
                                       "rows": count})
                cur.execute("SELECT " + ", ".join(ORIGIN_FIELDS) + " FROM lakehouse.origin_stats()")
                arm["samples"][-1]["origin"] = dict(zip(ORIGIN_FIELDS, cur.fetchone()))

        verify_paired_results(q, arm["samples"])
        arm["backend_pids"] = sorted(arm["backend_pids"])
        if len(arm["backend_pids"]) != 1:
            raise SystemExit(f"{q}: backend changed mid-arm: "
                             f"{arm['backend_pids']}")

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
    cur.execute("SHOW lakehouse.cache_enabled")
    receipts["cache_enabled_end"] = cur.fetchone()[0]
    with open("rebaseline-receipts.json", "w") as f:
        json.dump(receipts, f, indent=1)
    print("receipts: rebaseline-receipts.json")


if __name__ == "__main__":
    main()
