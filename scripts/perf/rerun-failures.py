import hashlib, json, os, statistics, sys, time
import psycopg2

DSN = "dbname=smoke host=/tmp port=5595 user=vsingh"
QDIR = "/home/vsingh/pgdatalake/scripts/perf/tpcds/queries99"
JOBS = [("q14", "query14.sql", 3600), ("q15", "query15.sql", 3600),
        ("q39", "query39.sql", 900), ("q54", "query54.sql", 3600),
        ("q74", "query74.sql", 900), ("q76", "query76.sql", 3600),
        ("q82", "query82.sql", 900), ("q89", "query89.sql", 3600),
        ("q90", "query90.sql", 900), ("q95", "query95.sql", 3600)]

conn = psycopg2.connect(DSN)
conn.autocommit = True
cur = conn.cursor()
cur.execute("SELECT pg_backend_pid()")
pid = cur.fetchone()[0]
print("backend pid:", pid, flush=True)
out = {}
for name, f, cap_s in JOBS:
    sql = open(f"{QDIR}/{f}").read().strip().rstrip(";")
    cur.execute("SET statement_timeout = %s", (cap_s * 1000,))
    cur.execute("SELECT lakehouse.origin_stats_reset()")
    try:
        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        wall = time.perf_counter() - t0
        digest = hashlib.md5(repr(rows).encode()).hexdigest()[:12]
        cur.execute("SELECT head_gets, whole_gets, whole_bytes, range_gets, range_bytes "
                    "FROM lakehouse.origin_stats()")
        o = dict(zip(("head","whole_get","whole_bytes","range_get","range_bytes"), cur.fetchone()))
        out[name] = {"status": "ok", "wall_s": round(wall,2), "rows": len(rows),
                     "digest": digest, "origin": o, "cap_s": cap_s}
        print(f"{name}: OK {wall:.2f}s rows={len(rows)} digest={digest} origin={o}", flush=True)
    except Exception as e:
        out[name] = {"status": f"TIMEOUT_OR_ERROR({cap_s}s)", "err": str(e)[:80], "cap_s": cap_s}
        print(f"{name}: FAILED ({cap_s}s cap): {str(e)[:70]}", flush=True)
with open("/tmp/rerun-receipts.json", "w") as f:
    json.dump({"backend_pid": pid, "queries": out}, f, indent=1)
print("receipts: /tmp/rerun-receipts.json", flush=True)
