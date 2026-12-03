#!/usr/bin/env python3
"""SF1 qualification sweep: all TPC-DS queries, parallel workers.

Per query: origin reset, EXPLAIN (plan+total cost), timed run
(per-query timeout), digest, origin snapshot, status. One live
backend per WORKER (counters are per-backend). Shards are disjoint
so workers don't share backends.
"""
import hashlib, json, os, statistics, sys, time
import psycopg2

QDIR = os.environ.get("QUERY_DIR", "/home/vsingh/pgdatalake/scripts/perf/tpcds/queries99")
DSN = os.environ.get("DSN", "dbname=smoke host=/tmp port=5595 user=vsingh")
SHARD = int(os.environ.get("SHARD", "0"))
NWORKERS = int(os.environ.get("NWORKERS", "3"))
SAMPLES = int(os.environ.get("SAMPLES", "1"))
CAP = int(os.environ.get("CAP", "900"))

def main():
    queries = sorted((f for f in os.listdir(QDIR) if f.startswith("query")),
                     key=lambda f: int(''.join(c for c in f if c.isdigit())))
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
    # skip queries already completed by an earlier worker run (their
    # receipts live in the previous run's logs)
    done = set()
    for f in os.listdir("/tmp"):
        if f.startswith("sweep99-w") and f.endswith(".log"):
            for ln in open(f"/tmp/{f}"):
                # only SUCCESS lines carry " ok p50="; failure lines print
                # " p50=-" and MUST re-run (skipping them would permanently
                # drop a query that never produced a receipt)
                if " ok p50=" in ln:
                    done.add(ln.split(":")[0].strip())
    shard = [q for q in shard if ''.join(c for c in q if c.isdigit()) not in done]
    out = {"worker": SHARD, "backend_pid": pid, "queries": {}}
    print(f"worker {SHARD}: pid {pid}, {len(shard)} queries "
          f"(skipping {len(done)} done)", flush=True)
    for qf in shard:
        n = ''.join(c for c in qf if c.isdigit())
        sql = open(os.path.join(QDIR, qf)).read().strip().rstrip(";")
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
                # WITHIN-BINARY digest only: md5(repr(rows)) is row-ORDER
                # sensitive, so cross-binary comparison legitimately differs
                # for parallel plans without full ORDER BY (values verified
                # equal separately when comparing binaries)
                digest = hashlib.md5(repr(rows).encode()).hexdigest()[:12]
                rec["runs"].append({"wall_s": round(wall, 2), "rows": len(rows), "digest": digest})
            except Exception as e:
                rec["status"] = f"RUN_FAIL({i}): {str(e)[:150]}"
                break
        if rec["status"] == "ok":
            digests = {r["digest"] for r in rec["runs"]}
            rec["digest"] = digests.pop() if len(digests) == 1 else "MISMATCH:" + ",".join(sorted(digests))[:40]
            walls = [r["wall_s"] for r in rec["runs"]]
            rec["p50"] = statistics.median(walls)
            rec["range"] = [min(walls), max(walls)]
        cur.execute("SELECT head_gets, whole_gets, whole_bytes, range_gets, range_bytes "
                    "FROM lakehouse.origin_stats()")
        rec["origin"] = dict(zip(("head", "whole_get", "whole_bytes", "range_get", "range_bytes"),
                                 cur.fetchone()))
        out["queries"][n] = rec
        print(f"{n}: {rec['status']} p50={rec.get('p50', '-')} "
              f"digest={rec.get('digest', '-')} origin={rec['origin']}", flush=True)
    with open(f"/tmp/sweep99-worker{SHARD}.json", "w") as f:
        json.dump(out, f, indent=1)
    print(f"worker {SHARD} done", flush=True)

if __name__ == "__main__":
    main()
