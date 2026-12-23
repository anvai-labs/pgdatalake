#!/usr/bin/env python3
"""R2 load drill for the publication scheduler (module 04c, delivery row 5).

Inserts into one staged table at a declared rate for a declared time and
samples the age of its oldest unpublished segment once a second from
`lakehouse.publication_status`. The roadmap's R2 gate asks that this age
stays within the table's delay plus one worker sleep:

    bound = lakehouse.publish_max_delay + lakehouse.publish_max_lag

The samples run in step with the inserts, so the drill also computes the
exact lag of every segment: its snapshot's commit time in the remote table
minus its staging time in the ledger.

The drill passes when every sampled age and every segment's lag is within
the bound, no publish of the table failed, every inserted row is published at the end and the table
then returns exactly the inserted rows.

It needs a PostgreSQL server with the lakehouse library preloaded and the
publisher worker running for the target database, and the fixture stack's
REST catalog and S3 store. It creates one remote table and the SQL objects
named below, and drops them at the end. It drops only what it created: if a
run was killed, drop its leftovers by hand (table pub_drill_load, wrapper
pubdrill_wrapper, remote table pubdrill.load). Python 3 standard library and
`psql` only.

The ages are an operational distribution over a sustained load, not timing
samples of a benchmark arm (RULES section 10), so the receipt reports
percentiles of them and the method: nearest rank over the one-second samples
taken while rows were being inserted and until the table drained.
"""

import argparse
import json
import math
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

NAMESPACE = "pubdrill"
REMOTE_TABLE = "load"
LOCAL_TABLE = "pub_drill_load"
WRAPPER = "pubdrill_wrapper"
# segments one publish takes at most (publisher.c)
CLAIM_CAP = 256
SERVER = "pubdrill_srv"


def percentile(values, pct):
    """Nearest-rank percentile of a non-empty list."""
    if not values:
        raise ValueError("no values")
    if not 0 < pct <= 100:
        raise ValueError("percentile out of range")
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100.0 * len(ordered)))
    return ordered[rank - 1]


def judge(ages, bound_s, inserted, published_rows, read_rows, failures,
          unpublished_at_end, expected_samples, lags, unknown_snapshots):
    """The drill's verdict: a list of reasons it failed, empty on a pass."""
    reasons = []
    if not lags:
        reasons.append("no segment's publication lag could be computed")
    elif max(lags) > bound_s:
        reasons.append(
            f"a segment was published {max(lags):.1f}s after it was staged, "
            f"over the bound of {bound_s}s")
    if unknown_snapshots:
        reasons.append(
            f"{unknown_snapshots} published segments name a snapshot the remote "
            "table does not list")
    if not ages:
        reasons.append("no age was sampled")
    elif max(ages) > bound_s:
        reasons.append(
            f"the oldest unpublished segment reached {max(ages):.1f}s, "
            f"over the bound of {bound_s}s")
    # a sampler that mostly failed proves nothing about the age
    if len(ages) < 0.9 * expected_samples:
        reasons.append(
            f"only {len(ages)} of about {expected_samples} samples were taken")
    if inserted <= 0:
        reasons.append("no row was inserted")
    if failures:
        reasons.append(
            f"the table's publish failed: up to {failures} consecutive failures were seen")
    if unpublished_at_end:
        reasons.append(
            f"{unpublished_at_end} segments were still unpublished at the end")
    if published_rows != inserted:
        reasons.append(
            f"{published_rows} rows are in published segments, {inserted} were inserted")
    if read_rows != inserted:
        reasons.append(f"the table returns {read_rows} rows, {inserted} were inserted")
    return reasons


def summarize(ages):
    if not ages:
        return {"count": 0}
    return {
        "count": len(ages),
        "p50_s": round(percentile(ages, 50), 2),
        "p95_s": round(percentile(ages, 95), 2),
        "p99_s": round(percentile(ages, 99), 2),
        "max_s": round(max(ages), 2),
    }


def utc(epoch_s):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


class Psql:
    def __init__(self, psql, dbname):
        self.base = [psql, "-X", "-v", "ON_ERROR_STOP=1", "-d", dbname]

    def run(self, sql):
        subprocess.run(self.base + ["-q", "-c", sql], check=True,
                       stdout=subprocess.DEVNULL)

    def value(self, sql):
        out = subprocess.run(self.base + ["-tAq", "-c", sql], check=True,
                             capture_output=True, text=True).stdout
        return out.strip()


def rest(uri, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"{uri}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as reply:
            raw = reply.read()
            return reply.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as err:
        return err.code, None


def catalog_prefix(uri, warehouse):
    status, cfg = rest(uri, "GET", f"/v1/config?warehouse={warehouse}")
    if status != 200:
        raise SystemExit(f"catalog config: HTTP {status}")
    prefix = cfg.get("defaults", {}).get("prefix") or cfg.get("overrides", {}).get("prefix")
    if not prefix:
        raise SystemExit("the catalog config carries no warehouse prefix")
    return prefix


def create_remote(uri, prefix):
    status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces",
                     {"namespace": [NAMESPACE], "properties": {}})
    if status not in (200, 201, 409):
        raise SystemExit(f"namespace create: HTTP {status}")
    status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces/{NAMESPACE}/tables", {
        "name": REMOTE_TABLE,
        "schema": {"type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": False},
            {"id": 2, "name": "val", "type": "string", "required": False}]},
        "properties": {"format-version": "2"},
        "write": {"order": {"order-id": 0, "fields": []}}})
    if status != 200:
        raise SystemExit(
            f"create of {NAMESPACE}.{REMOTE_TABLE}: HTTP {status} "
            "(409: it exists; another drill may be running, or one left it)")


def drop_remote(uri, prefix):
    status, _ = rest(
        uri, "DELETE",
        f"/v1/{prefix}/namespaces/{NAMESPACE}/tables/{REMOTE_TABLE}?purge=true")
    return status in (204, 404)


def remote_snapshots(uri, prefix):
    """Snapshot id -> commit time in epoch milliseconds, or None."""
    status, body = rest(uri, "GET",
                        f"/v1/{prefix}/namespaces/{NAMESPACE}/tables/{REMOTE_TABLE}")
    if status != 200:
        return None
    return {int(snap["snapshot-id"]): int(snap["timestamp-ms"])
            for snap in (body.get("metadata") or {}).get("snapshots", [])}


def decompose(ledger_rows, snapshot_ms):
    """Split each snapshot's lag into the wait and the publish.

    The newest segment of a snapshot was staged just before the worker
    claimed the batch, so (to within one insert period) the claim time is
    that segment's staging time. Per snapshot this gives the wait of its
    oldest segment before the claim, and the time from the claim to the
    snapshot's commit. Returns (waits, publish_durations) in seconds.

    A publish takes at most CLAIM_CAP segments. When one snapshot holds that
    many, its newest segment was not the newest one waiting, the claim time
    is unknown, and the split is not computed: (None, None).
    """
    first, last, count = {}, {}, {}
    for snapshot_id, staged_ms in ledger_rows:
        if snapshot_id in snapshot_ms:
            first[snapshot_id] = min(first.get(snapshot_id, staged_ms), staged_ms)
            last[snapshot_id] = max(last.get(snapshot_id, staged_ms), staged_ms)
            count[snapshot_id] = count.get(snapshot_id, 0) + 1
    if any(n >= CLAIM_CAP for n in count.values()):
        return None, None
    waits = [(last[sid] - first[sid]) / 1000.0 for sid in sorted(first)]
    publishes = [(snapshot_ms[sid] - last[sid]) / 1000.0 for sid in sorted(first)]
    return waits, publishes


def parse_ledger(text):
    """psql's `snapshot_id|staged_ms` lines as (int, int) pairs.

    The snapshot id is read as an integer: a float cannot hold its 19 digits.
    """
    rows = []
    for line in text.splitlines():
        snapshot_id, staged_ms = line.split("|")
        rows.append((int(snapshot_id), int(float(staged_ms))))
    return rows


def segment_lags(ledger_rows, snapshot_ms):
    """Seconds from each segment's staging to its snapshot's commit time.

    ledger_rows: (published_snapshot_id, staged_at in epoch ms) per published
    segment. Returns the lags and the count of segments whose snapshot the
    remote table does not list.
    """
    lags, unknown = [], 0
    for snapshot_id, staged_ms in ledger_rows:
        if snapshot_id not in snapshot_ms:
            unknown += 1
        else:
            lags.append((snapshot_ms[snapshot_id] - staged_ms) / 1000.0)
    return lags, unknown


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rate", type=float, default=5.0,
                    help="insert transactions per second, one row each (default 5)")
    ap.add_argument("--duration", type=int, default=600,
                    help="seconds of inserting (default 600)")
    ap.add_argument("--dbname", default=os.environ.get("PGDATABASE", "postgres"))
    ap.add_argument("--psql", default=os.environ.get("PSQL", "psql"))
    ap.add_argument("--catalog", default="http://localhost:8181/catalog")
    ap.add_argument("--s3", default="http://localhost:9000")
    ap.add_argument("--warehouse", default="smoke")
    ap.add_argument("--s3-access-key", default="lakehouse-test",
                    help="the fixture stack's synthetic key")
    ap.add_argument("--s3-secret-key", default="lakehouse-test-password",
                    help="the fixture stack's synthetic secret")
    ap.add_argument("--commit", default="unknown",
                    help="the commit the server was built from, for the receipt")
    ap.add_argument("--build", default="unknown",
                    help="the build type (for example cassert or release), for the receipt")
    ap.add_argument("--receipt", help="write the receipt as JSON to this path")
    args = ap.parse_args(argv)
    if args.rate <= 0 or args.duration <= 0:
        ap.error("--rate and --duration must be positive")

    db = Psql(args.psql, args.dbname)
    if db.value("SELECT count(*) FROM pg_stat_activity"
                " WHERE backend_type = 'lakehouse publisher'") == "0":
        raise SystemExit("no lakehouse publisher worker is running on this server")
    version = db.value("SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")
    if not version:
        raise SystemExit("the lakehouse extension is not installed in this database")
    delay_s = int(db.value(
        "SELECT (setting::bigint * CASE unit WHEN 'ms' THEN 1 ELSE 1000 END) / 1000"
        " FROM pg_settings WHERE name = 'lakehouse.publish_max_delay'"))
    lag_s = int(db.value(
        "SELECT (setting::bigint * CASE unit WHEN 'ms' THEN 1 ELSE 1000 END) / 1000"
        " FROM pg_settings WHERE name = 'lakehouse.publish_max_lag'"))
    target_bytes = db.value("SHOW lakehouse.publish_target_bytes")
    bound_s = delay_s + lag_s

    prefix = catalog_prefix(args.catalog, args.warehouse)
    create_remote(args.catalog, prefix)
    created_sql = False
    try:
        db.run(f"""
            CREATE FOREIGN DATA WRAPPER {WRAPPER}
                HANDLER lakehouse.lakehouse_fdw_handler;
            CREATE SERVER {SERVER} FOREIGN DATA WRAPPER {WRAPPER}
                OPTIONS (endpoint '{args.catalog}', warehouse '{args.warehouse}',
                         s3_endpoint '{args.s3}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER {SERVER}
                OPTIONS (s3_access_key '{args.s3_access_key}',
                         s3_secret_key '{args.s3_secret_key}');
            CREATE TABLE {LOCAL_TABLE} (id bigint, val text) USING lakehouse
                WITH (write_mode = 'staged', auto_publish = 'on');
            SELECT lakehouse.attach_table('{LOCAL_TABLE}'::regclass,
                '{NAMESPACE}.{REMOTE_TABLE}', '{SERVER}');
        """)
        created_sql = True

        started_wall = time.time()
        ages = []
        sample_errors = [0]
        worst_failures = [0]
        loads = []
        worst_sample_at = [started_wall]
        inserted = [0]
        insert_errors = [0]
        stop_sampling = threading.Event()

        def sampler():
            next_at = time.monotonic()
            while not stop_sampling.is_set():
                try:
                    out = db.value(
                        "SELECT coalesce(extract(epoch FROM max(oldest_age)), 0)"
                        " || ' ' || coalesce(max(consecutive_failures), 0)"
                        " FROM lakehouse.publication_status"
                        f" WHERE relation = '{LOCAL_TABLE}'::regclass")
                    age, fails = out.split()
                    ages.append(float(age))
                    if float(age) >= max(ages):
                        worst_sample_at[0] = time.time()
                    worst_failures[0] = max(worst_failures[0], int(fails))
                except (subprocess.CalledProcessError, ValueError):
                    sample_errors[0] += 1
                try:
                    with open("/proc/loadavg", encoding="ascii") as f:
                        loads.append(float(f.read().split()[0]))
                except (OSError, ValueError):
                    pass
                next_at += 1.0
                stop_sampling.wait(max(0.0, next_at - time.monotonic()))

        watcher = threading.Thread(target=sampler, daemon=True)
        started = time.time()
        watcher.start()
        period = 1.0 / args.rate
        t0 = time.monotonic()
        n = 0
        while True:
            due = t0 + n * period
            now = time.monotonic()
            if due - t0 >= args.duration:
                break
            if due > now:
                time.sleep(due - now)
            try:
                db.run(f"INSERT INTO {LOCAL_TABLE} VALUES ({n}, 'drill-{n}')")
                inserted[0] += 1
            except subprocess.CalledProcessError:
                insert_errors[0] += 1
            n += 1
        insert_seconds = time.monotonic() - t0

        # the last rows are published within the bound; allow one publish more
        drain_deadline = time.monotonic() + bound_s + 30
        while time.monotonic() < drain_deadline:
            if db.value("SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                        f" WHERE relid = '{LOCAL_TABLE}'::regclass AND NOT published") == "0":
                break
            time.sleep(1)
        drain_seconds = time.monotonic() - t0 - insert_seconds
        stop_sampling.set()
        watcher.join(timeout=30)

        unpublished = int(db.value(
            "SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
            f" WHERE relid = '{LOCAL_TABLE}'::regclass AND NOT published"))
        published_rows = int(db.value(
            "SELECT coalesce(sum(row_count), 0) FROM lakehouse.lakehouse_delta_segments"
            f" WHERE relid = '{LOCAL_TABLE}'::regclass AND published"))
        # a failure that a later success cleared is seen only by the sampler
        failures = worst_failures[0]
        read_rows = int(db.value(
            f"SELECT count(*) FROM (SELECT DISTINCT id FROM {LOCAL_TABLE}) t"))
        total_rows = int(db.value(f"SELECT count(*) FROM {LOCAL_TABLE}"))
        snapshot_ms = remote_snapshots(args.catalog, prefix) or {}
        ledger = parse_ledger(db.value(
            "SELECT published_snapshot_id, extract(epoch FROM staged_at) * 1000"
            " FROM lakehouse.lakehouse_delta_segments"
            f" WHERE relid = '{LOCAL_TABLE}'::regclass AND published"))
        lags, unknown_snapshots = segment_lags(ledger, snapshot_ms)
        waits, publishes = decompose(ledger, snapshot_ms)
        worst_staged_ms = max(
            ((snapshot_ms[sid] - staged, staged) for sid, staged in ledger
             if sid in snapshot_ms), default=(0, 0))[1]

        expected_samples = int(insert_seconds + drain_seconds)
        reasons = judge(ages, bound_s, inserted[0], published_rows, read_rows,
                        failures, unpublished, expected_samples, lags,
                        unknown_snapshots)
        if total_rows != read_rows:
            reasons.append(f"the table returns {total_rows} rows but {read_rows} distinct ids")
        if insert_errors[0]:
            reasons.append(f"{insert_errors[0]} inserts failed")
        receipt = {
            "drill": "publication load drill (module 04c, R2 gate)",
            "evidence": "local runtime against the emulator fixture stack (RULES section 10)",
            "commit": args.commit,
            "build": args.build,
            "extension_version": version,
            "started_utc": utc(started),
            "settings": {
                "publish_max_delay_s": delay_s,
                "publish_max_lag_s": lag_s,
                "publish_target_bytes": target_bytes,
            },
            "load": {
                "declared_rate_per_s": args.rate,
                "declared_duration_s": args.duration,
                "rows_inserted": inserted[0],
                "achieved_rate_per_s": round(inserted[0] / insert_seconds, 2),
                "insert_seconds": round(insert_seconds, 1),
                "drain_seconds": round(drain_seconds, 1),
            },
            "oldest_unpublished_age": summarize(ages),
            "age_method": "one-second samples of lakehouse.publication_status.oldest_age"
                          " during the inserts and the drain; nearest-rank percentiles."
                          " The samples run in step with the inserts, so they can miss"
                          " the peak just before a publish by up to a second",
            "worst_sample_at_utc": utc(worst_sample_at[0]),
            "segment_publication_lag": summarize(lags),
            "worst_lag_staged_at_utc": utc(worst_staged_ms / 1000.0),
            "lag_method": "for every published segment, its snapshot's timestamp-ms in"
                          " the remote table minus its staged_at in the ledger; both"
                          " are read from this host's clock",
            "wait_before_claim": (summarize(waits) if waits is not None else
                                  "not computed: a publish took the claim cap of"
                                  f" {CLAIM_CAP} segments"),
            "claim_to_commit": (summarize(publishes) if publishes is not None else
                                "not computed, for the same reason"),
            "split_method": "per snapshot: its newest segment's staged_at stands for the"
                            " worker's claim (to within one insert period); the wait is"
                            " that minus its oldest segment's staged_at, and the publish"
                            " is the snapshot's timestamp-ms minus it",
            "bound_s": bound_s,
            "host_load_1min": ({"min": min(loads), "max": max(loads)} if loads
                               else "not available on this platform"),
            "sample_errors": sample_errors[0],
            "worst_consecutive_publish_failures": failures,
            "unpublished_segments_at_end": unpublished,
            "rows_in_published_segments": published_rows,
            "rows_read_back": total_rows,
            "remote_snapshots": len(snapshot_ms),
            "verdict": "PASS" if not reasons else "FAIL",
            "reasons": reasons,
        }
        text = json.dumps(receipt, indent=2)
        print(text)
        if args.receipt:
            with open(args.receipt, "w", encoding="utf-8") as out:
                out.write(text + "\n")
        return 0 if not reasons else 1
    finally:
        if created_sql:
            try:
                db.run(f"DROP TABLE IF EXISTS {LOCAL_TABLE};"
                       f" DROP FOREIGN DATA WRAPPER IF EXISTS {WRAPPER} CASCADE")
            except subprocess.CalledProcessError:
                print("cleanup: could not drop the drill's SQL objects", file=sys.stderr)
        if not drop_remote(args.catalog, prefix):
            print("cleanup: could not drop the drill's remote table", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
