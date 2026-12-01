#!/usr/bin/env python3
"""Step-1 rebaseline (spec 15 §6.3a): exact-attribution receipts for the
cache-regression queries.

Per query: reset lakehouse.origin_stats(), capture the plan shape
(EXPLAIN, COSTS OFF — planning is deterministic), then N measured runs
on ONE backend with wall time, exact result digest (md5 of the
deterministic ordered output) and the origin counters after each run.
Reports p50/p95 of wall time plus per-run origin deltas. The single
backend is required: the block cache and the origin counters are both
per-backend.
"""

import hashlib
import os
import statistics
import subprocess
import sys

PSQL = [os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1"]

QUERIES = {
    "q1": "query1.sql",
    "q9": "query9.sql",
    "q10": "query10.sql",
}


def psql(db, statements, timeout=1200):
    result = subprocess.run(
        PSQL + ["-h", os.environ.get("PGHOST", "/tmp"),
                "-p", os.environ.get("PGPORT", "5595"),
                "-U", os.environ.get("PGUSER", "postgres"),
                "-d", db],
        input=statements, capture_output=True, text=True, timeout=timeout,
        env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout


def run_one(db, query_sql, samples):
    reset = "SELECT lakehouse.origin_stats_reset();\n"
    plan = psql(db, reset + "EXPLAIN (COSTS OFF) " + query_sql)

    def node_summary(text):
        kinds = []
        for ln in text.splitlines():
            t = ln.strip()
            if t.startswith("->"):
                kinds.append(t.split("->", 1)[1].strip().split("(", 1)[0]
                             .split(" on ", 1)[0].strip())
        return kinds

    runs, digests, origin_deltas = [], [], []
    for _ in range(samples):
        stmt = (reset
                + "\\timing on\n"
                + query_sql
                + "\nSELECT head_gets, whole_gets, range_gets,"
                  " range_bytes, stream_gets FROM"
                  " lakehouse.origin_stats();\n")
        out = psql(db, stmt)
        lines = out.splitlines()
        # the origin row is the last pipe-delimited line (5 fields); the
        # trailing lines are psql's own "Time:" outputs, one per statement
        origin_line = [ln for ln in lines if ln.count("|") == 4][-1]
        origin = [int(x) for x in origin_line.split("|")]
        timing = [ln for ln in lines if ln.startswith("Time:")]
        # Time lines appear per statement: the QUERY's is the first one
        # (the origin SELECT's own timing follows it)
        secs = float(timing[0].split()[1]) / 1000.0
        body = "\n".join(
            ln for ln in lines
            if not ln.startswith("Time:") and ln != origin_line)
        digest = hashlib.md5(body.encode()).hexdigest()[:12]
        runs.append(secs)
        digests.append(digest)
        origin_deltas.append(origin)

    return {
        "plan_nodes": node_summary(plan),
        "runs": runs,
        "digest": digests[0],
        "digests_match": len(set(digests)) == 1,
        "p50": statistics.median(runs),
        "p95": max(sorted(runs)[int(0.95 * (len(runs) - 1))], runs[-1]),
        "origin_last": origin_deltas[-1],
        "origin_deltas": origin_deltas,
    }


def main():
    db = os.environ.get("PGDATABASE", "smoke")
    samples = int(os.environ.get("SAMPLES", "3"))
    qdir = os.environ.get("QUERY_DIR", "scripts/perf/tpcds/queries")
    which = sys.argv[1:] or list(QUERIES)
    for q in which:
        with open(os.path.join(qdir, QUERIES[q])) as f:
            query_sql = f.read()
        r = run_one(db, query_sql, samples)
        print(f"{q}: p50={r['p50']:.1f}s p95={r['p95']:.1f}s "
              f"samples={samples} digest={r['digest']} "
              f"digests_match={r['digests_match']}")
        print(f"  plan: {' -> '.join(r['plan_nodes'])}")
        o = r["origin_last"]
        print(f"  origin(run last): HEAD={o[0]} wholeGET={o[1]} "
              f"rangeGET={o[2]} rangeBytes={o[3]} streams={o[4]}",
              flush=True)


if __name__ == "__main__":
    main()
