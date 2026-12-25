"""DuckDB over the same TPC-DS data, with the Iceberg semantics controlled.

DuckDB never reads a directory here. Every table is bound at the snapshot the
catalog names when the run starts, and that snapshot (and the table's
metadata location) is read again when the run ends: a table whose pointer
moved has its rows marked invalid. A raw Parquet read would bypass Iceberg:
it ignores which snapshot is current, which files are live, and every delete.

Two bindings, each recorded:

- ``iceberg`` (default): ``iceberg_scan`` at the table's metadata path with
  ``snapshot_from_id``, which selects the live files from the manifests and
  applies deletes.
- ``files``: the live data files of that snapshot, listed by
  ``iceberg_metadata`` at the same snapshot id, read with ``read_parquet``.
  A floor for the cost of the Iceberg binding itself; it is admitted only for
  a table whose files are all live data (the list proves it).

Per query and thread count: the plan, the timed samples with their digests,
and the requests of one more execution through a logging reverse proxy in
front of the object store (HEAD, whole GET, ranged GET, LIST, bytes), so
DuckDB's requests are counted without the proxy in the timing path.

Queries are run as written, with recorded rewrites: the two the earlier
comparison needed for DuckDB's dialect (q76, q81) and the integer division of
q22, where PostgreSQL truncates and DuckDB does not. Others are found by the
digest comparison: with ``--pg-sweep-records`` (a sweep's ``queries.jsonl``)
each digest is compared with PostgreSQL's. With --pg-dsn the first 50
normalized differences are kept if both engines reproduce their digests.
Use --rewrites scripts/perf/tpcds/household-division.json in a separate
q37/q77 control to test PostgreSQL integer division semantics.

Environment: S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY for the object store.
Needs duckdb (with its httpfs and iceberg extensions) and, for the mismatch
rows, psycopg2; neither is a dependency of the repository.
"""

import argparse
import csv
import datetime
import decimal
import hashlib
import http.client
import json
import os
import re
import statistics
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import aws_cost
from pinned_receipt import result_digest
from tpcds_sweep import csv_row, query_texts

REWRITES = {
    76: [(r"w_warehouse_name,\s*d_week_seq\s+limit", "w_warehouse_name,d1.d_week_seq LIMIT")],
    81: [(r"\breturns\b", '"returns"')],
    # PostgreSQL divides integer by integer with truncation; DuckDB's `/` does not.
    22: [(r"inv_after\s*/\s*inv_before", "inv_after // inv_before")],
    # a derived table aliased `at`, a word DuckDB reserves
    94: [(r"\)\s*at\b", ') AS "at"')],
}
MISMATCH_ROWS = 50


# ---------------------------------------------------------------- pure helpers

def rewrite(number, sql, extra=None):
    """The query as DuckDB runs it, and the rewrites applied."""
    applied = []
    for pattern, replacement in {**REWRITES, **(extra or {})}.get(number, []):
        sql, count = re.subn(pattern, replacement, sql, flags=re.I)
        if count:
            applied.append({"pattern": pattern, "replacement": replacement, "count": count})
    return sql, applied


def query_record(number, source, threads, extra):
    """Keep source identity comparable with PG and identify the actual DuckDB text."""
    sql, applied = rewrite(number, source, extra)
    return sql, {"status": "ok", "samples": [], "rewrites": applied, "threads": threads,
                 "sql_sha256": hashlib.sha256(source.encode()).hexdigest(),
                 "executed_sql_sha256": hashlib.sha256(sql.encode()).hexdigest()}


def classify(method, path):
    """The request kind of one object-store request."""
    if method == "HEAD":
        return "head"
    if method != "GET":
        return "other"
    query = urllib.parse.parse_qs(path.partition("?")[2], keep_blank_values=True)
    if ("continuation-token" in query or "marker" in query
            or any(v in ("1", "2") for v in query.get("list-type", []))):
        return "list"
    return "get"


def summarize_requests(entries):
    """The proxy's log lines as one ledger: attempts by kind, and bytes."""
    ledger = {"head": 0, "whole_get": 0, "range_get": 0, "list": 0, "other": 0}
    whole_bytes = range_bytes = 0
    for entry in entries:
        kind = entry.get("kind") or classify(entry["method"], entry["path"])
        if kind == "get":
            kind = "range_get" if entry.get("range") else "whole_get"
        ledger[kind] += 1
        if kind == "whole_get":
            whole_bytes += entry["bytes"]
        elif kind == "range_get":
            range_bytes += entry["bytes"]
    ledger["whole_bytes"] = whole_bytes
    ledger["range_bytes"] = range_bytes
    return ledger


def normalize(value):
    """A value as the engines can be compared: numbers without their scale,
    dates and times by their text, anything else by its typed text."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, float):
        return value
    if isinstance(value, (datetime.date, datetime.time, datetime.datetime, datetime.timedelta)):
        return value.isoformat()
    return f"{type(value).__name__}:{value!r}"


def rows_digest(rows):
    """The repository's result digest where every value is of a type it
    encodes, else a digest of the normalized rows; which one is returned."""
    try:
        count, digest = result_digest(rows)
        return count, digest, "sha256-sorted-row-json-v1"
    except TypeError:
        lines = sorted(json.dumps([normalize(v) for v in row], default=str) for row in rows)
        digest = hashlib.sha256()
        for line in lines:
            digest.update(line.encode() + b"\n")
        return len(lines), digest.hexdigest(), "normalized-row-json-v1"


def differing_rows(left, right, limit=MISMATCH_ROWS):
    """(rows only in left, rows only in right) as normalized tuples, to the
    limit each: a multiset difference, so duplicates are respected."""
    left_rows = Counter(tuple(normalize(v) for v in row) for row in left)
    right_rows = Counter(tuple(normalize(v) for v in row) for row in right)
    only_left = left_rows - right_rows          # Counter subtraction keeps the positives
    only_right = right_rows - left_rows
    return ([list(row) for row in only_left.elements()][:limit],
            [list(row) for row in only_right.elements()][:limit])


# ------------------------------------------------------ the logging reverse proxy

class ProxyLog:
    def __init__(self):
        self.entries = []
        self.lock = threading.Lock()

    def mark(self):
        with self.lock:
            return len(self.entries)

    def begin(self, method, path, requested):
        with self.lock:
            index = len(self.entries)
            self.entries.append({"kind": classify(method, path), "range": requested,
                                 "bytes": 0, "status": None, "ms": None})
            return index

    def finish(self, index, status, sent, elapsed):
        with self.lock:
            self.entries[index] = dict(self.entries[index], status=status, bytes=sent,
                                       ms=round(elapsed * 1000, 2))

    def since(self, mark):
        with self.lock:
            return self.entries[mark:]


def proxy_block(log, offset, cost, start, number, arm, phase, status):
    # Consecutive slices cover setup and teardown too. Admission fixes the
    # request's owner even when the response finishes after the next mark.
    entries = log.since(offset)
    counts = summarize_requests(entries)
    cost.record(start, number, arm, phase, status, basis="proxy",
                get=counts["whole_get"] + counts["range_get"],
                head=counts["head"], listing=counts["list"])
    return offset + len(entries), counts


def start_proxy(target_host, target_port, log, port):
    """A reverse proxy in a daemon thread: forwards every request with its
    headers as sent (the signature covers the Host the client signed) and
    appends one line per request to ``log``."""
    class Forward(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):          # noqa: D102 - the log is ours
            pass

        def _forward(self):
            started = time.perf_counter()
            index = log.begin(self.command, self.path, self.headers.get("Range"))
            headers = {k: v for k, v in self.headers.items()
                       if k.lower() not in ("connection", "keep-alive", "transfer-encoding",
                                            "expect")}
            sent = 0
            status = None
            try:
                upstream = http.client.HTTPConnection(target_host, target_port, timeout=120)
                upstream.request(self.command, self.path, headers=headers)
                response = upstream.getresponse()
                status = response.status
                self.send_response(status)
                for key, value in response.getheaders():
                    if key.lower() in ("transfer-encoding", "connection", "keep-alive"):
                        continue
                    self.send_header(key, value)
                self.send_header("Connection", "close")
                self.close_connection = True
                self.end_headers()
                while True:
                    chunk = response.read(1 << 20)
                    if not chunk:
                        break
                    sent += len(chunk)
                    self.wfile.write(chunk)
                upstream.close()
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as e:              # noqa: BLE001 - recorded, never raised
                try:
                    self.send_error(502, str(e)[:120])
                except Exception:               # noqa: BLE001
                    pass
            finally:
                log.finish(index, status, sent, time.perf_counter() - started)

        do_GET = _forward
        do_HEAD = _forward
        do_PUT = _forward
        do_POST = _forward

    server = ThreadingHTTPServer(("127.0.0.1", port), Forward)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# ----------------------------------------------------------------- the catalog

def catalog_tables(catalog, namespace):
    """The table names the REST catalog holds in ``namespace``."""
    base = f"{catalog.rstrip('/')}/namespaces/{urllib.parse.quote(namespace, safe='')}/tables"
    found, token = [], None
    while True:
        url = f"{base}?pageToken={urllib.parse.quote(token, safe='')}" if token else base
        with urllib.request.urlopen(url, timeout=30) as response:
            page = json.load(response)
        found.extend(item["name"] for item in page.get("identifiers", []))
        token = page.get("next-page-token")
        if not token:
            return sorted(set(found))


def tables_referenced(sql_texts, available):
    """``{table: table}`` for every table in ``available`` referenced by any
    query in ``sql_texts``, ignoring SQL line comments. Excludes CTE names and
    catches comma-joined tables."""
    combined = "\n".join(re.sub(r"--[^\n]*", "", sql) for sql in sql_texts)
    return {name: name for name in sorted(available)
            if re.search(rf"\b{re.escape(name)}\b", combined, flags=re.I)}


def catalog_table(catalog, namespace, table):
    """The catalog's answer for one table: where its metadata is, and which
    snapshot is current."""
    url = f"{catalog.rstrip('/')}/namespaces/{namespace}/tables/{table}"
    document = json.load(urllib.request.urlopen(url, timeout=30))
    return {"metadata_location": document["metadata-location"],
            "snapshot_id": document["metadata"]["current-snapshot-id"]}


def snapshots(catalog, namespace, names):
    return {name: catalog_table(catalog, namespace, names[name]) for name in sorted(names)}


def bind(duck, name, remote, state, binding):
    """One view over one table at the recorded snapshot."""
    path, snapshot = state["metadata_location"], state["snapshot_id"]
    if binding == "iceberg":
        duck.execute(f"CREATE VIEW {name} AS SELECT * FROM iceberg_scan('{path}', "
                     f"snapshot_from_id={snapshot})")
        return "iceberg"
    files = [row[0] for row in duck.execute(
        f"SELECT file_path FROM iceberg_metadata('{path}', snapshot_from_id={snapshot}) "
        f"WHERE content = 0 AND status IN (0, 1) ORDER BY file_path").fetchall()]
    kinds = [tuple(row) for row in duck.execute(
        f"SELECT DISTINCT content, status FROM iceberg_metadata('{path}', snapshot_from_id={snapshot})").fetchall()]
    if not files or any(content != 0 or status not in (0, 1) for content, status in kinds):
        raise SystemExit(f"{remote}: its snapshot holds deletes or removed files; the Parquet "
                         "floor is not its live data")
    duck.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({json.dumps(files)})")
    return "files"


# ------------------------------------------------------------------ the runner

def connect(endpoint, key, secret, threads, port=None):
    import duckdb
    host = f"127.0.0.1:{port}" if port else endpoint
    duck = duckdb.connect(config={"threads": str(threads)})
    duck.execute("LOAD httpfs; LOAD iceberg")
    duck.execute("SET enable_external_file_cache=false; SET enable_http_metadata_cache=false")
    duck.execute(f"CREATE SECRET rig (TYPE S3, KEY_ID '{key}', SECRET '{secret}', "
                 f"ENDPOINT '{host}', REGION 'us-east-1', USE_SSL false, URL_STYLE 'path')")
    return duck


def run_query(duck, sql, cap):
    """One execution under a cap. DuckDB has no statement timeout: a timer
    interrupts the connection when the cap passes."""
    timer = threading.Timer(cap, duck.interrupt)
    timer.daemon = True
    timer.start()
    started = time.perf_counter()
    try:
        duck.execute(sql)
        rows = duck.fetchall()
    except Exception as e:          # noqa: BLE001 - every failure is a recorded outcome
        timer.cancel()
        text = str(e)
        return ("timeout" if "INTERRUPT" in text.upper() else "error"), text[:200]
    timer.cancel()
    return time.perf_counter() - started, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--query-dir", default="scripts/perf/tpcds/queries99")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cohort", required=True)
    parser.add_argument("--catalog", required=True, help="REST catalog prefix up to the warehouse")
    parser.add_argument("--namespace", default="tpcds")
    parser.add_argument("--tables", type=Path,
                        help="JSON: the name a query uses -> the catalog's table name; "
                             "default: tables listed in the catalog namespace and referenced by the queries")
    parser.add_argument("--binding", choices=("iceberg", "files"), default="iceberg")
    parser.add_argument("--threads", nargs="+", type=int, default=[16, 1])
    parser.add_argument("--samples", type=int, default=3,
                        help="timed executions per query and thread count; 0 with --cap 0 plans only")
    parser.add_argument("--cap", type=int, default=900, help="seconds per execution")
    parser.add_argument("--rewrites", type=Path, help="JSON: query number -> [[pattern, repl], ...]")
    parser.add_argument("--s3-endpoint", default="192.168.1.89:19000")
    parser.add_argument("--proxy-port", type=int, default=19010)
    parser.add_argument("--no-requests", action="store_true", help="skip the counted pass")
    parser.add_argument("--pg-sweep-records", type=Path,
                        help="a sweep's queries.jsonl: compare digests with PostgreSQL's")
    parser.add_argument("--pg-arm", default="dynamic")
    parser.add_argument("--pg-dsn", help="PostgreSQL, to keep the rows of a digest mismatch")
    parser.add_argument("--only", type=lambda s: {int(x) for x in s.split(",") if x})
    parser.add_argument("--source-sha", default="")
    parser.add_argument("--configuration", default="")
    parser.add_argument("--profile-id", default="")
    aws_cost.add_options(parser)
    args = parser.parse_args()
    cost = aws_cost.RunCost(args)

    import duckdb
    key, secret = os.environ.get("S3_ACCESS_KEY_ID"), os.environ.get("S3_SECRET_ACCESS_KEY")
    if not key or not secret:
        raise SystemExit("S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required")
    args.out.mkdir(parents=True, exist_ok=True)
    names = json.loads(args.tables.read_text()) if args.tables else None
    if names:
        # a rig maps "the name a query uses" to "<namespace>.<table>"; the
        # catalog wants the table alone under the namespace
        names = {name: remote[len(args.namespace) + 1:] if remote.startswith(args.namespace + ".")
                 else remote for name, remote in names.items()}
    extra_rewrites = {}
    if args.rewrites:
        extra_rewrites = {int(q): [tuple(r) for r in rules]
                          for q, rules in json.loads(args.rewrites.read_text()).items()}
    queries = query_texts(args.query_dir, args.only)
    pg_digests, unverified = pg_reference(args.pg_sweep_records, args.pg_arm, queries)
    if names is None:
        names = tables_referenced(queries.values(),
                                  catalog_tables(args.catalog, args.namespace))
    before = snapshots(args.catalog, args.namespace, names)
    target_host, _, target_port = args.s3_endpoint.partition(":")
    log = ProxyLog()
    server = start_proxy(target_host, int(target_port or 9000), log, args.proxy_port) \
        if not args.no_requests and args.samples > 0 else None
    import psycopg2
    pg = psycopg2.connect(args.pg_dsn) if args.pg_dsn else None
    if pg is not None:
        pg.autocommit = True
        pg.cursor().execute("SELECT left(lakehouse.version(), 1)")
        pg.cursor().execute("SELECT set_config('statement_timeout', %s, false)", (f"{args.cap * 1000}",))

    records, started = {}, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    bindings, extensions = {}, []
    for threads in args.threads:
        arm = f"duck{threads}"
        start = time.monotonic_ns()
        duck = connect(args.s3_endpoint, key, secret, threads)
        if not extensions:
            extensions = [list(r) for r in duck.execute(
                "SELECT extension_name, extension_version, install_mode FROM duckdb_extensions() "
                "WHERE loaded").fetchall()]
        for name, remote in sorted(names.items()):
            bindings[name] = bind(duck, name, remote, before[name], args.binding)
        cost.record(start, None, arm, "direct_setup", "ok")
        for number, source in queries.items():
            start = time.monotonic_ns()
            sql, rec = query_record(number, source, threads, extra_rewrites)
            try:
                plan = duck.execute("EXPLAIN (FORMAT JSON) " + sql).fetchall()[0][1]
                rec["plan"] = json.loads(plan) if isinstance(plan, str) else plan
            except Exception as e:      # noqa: BLE001
                rec["status"] = f"EXPLAIN_FAIL: {str(e)[:200]}"
                cost.record(start, number, arm, "direct", rec["status"])
                records.setdefault(number, {})[arm] = rec
                write_line(args.out / "queries.jsonl", {str(number): {arm: rec}})
                write_line(args.out / "status.jsonl", {"q": number, "arm": arm, "status": rec["status"],
                                                       "p50": None, "rewrites": len(rec["rewrites"])})
                print(f"{arm} {number}: {rec['status']}", flush=True)
                continue
            if args.samples == 0:
                rec["status"] = "planned"          # the plan only: a parse and bind check
            else:
                outcome = run_query(duck, sql, args.cap)
                if isinstance(outcome[0], str):
                    rec["status"] = f"{'TIMEOUT' if outcome[0] == 'timeout' else 'RUN_FAIL'}: {outcome[1]}"
                else:
                    for _ in range(args.samples):
                        if rec["samples"]:
                            outcome = run_query(duck, sql, args.cap)
                            if isinstance(outcome[0], str):
                                rec["status"] = f"RUN_FAIL: {outcome[1]}"
                                break
                        count, digest, digest_format = rows_digest(outcome[1])
                        rec["samples"].append({"wall_s": round(outcome[0], 3), "rows": count, "digest": digest,
                                               "digest_format": digest_format})
                        if len(rec["samples"]) == 1:
                            rec["column_types"] = [type(v).__name__ for v in outcome[1][:1][0]] if outcome[1] else []
                    rec["rows"] = rec["samples"][0]["rows"]
                    rec["digest"] = rec["samples"][0]["digest"]
                    rec["digest_format"] = rec["samples"][0]["digest_format"]
                    digests = {s["digest"] for s in rec["samples"]}
                    if len(digests) != 1:
                        rec["status"] = "RESULT_MISMATCH"
                    else:
                        rec["p50"] = round(statistics.median(s["wall_s"] for s in rec["samples"]), 3)
            cost.record(start, number, arm, "direct", rec["status"])
            rec["pg_digest_match"] = digest_verdict(rec, number, pg_digests)
            if rec["pg_digest_match"] is not None:
                rec["pg_digest"] = pg_digests[number]
                if rec["pg_digest_match"] is False and pg is not None and rec["status"] == "ok":
                    rec["mismatch"] = keep_mismatch(pg, duck, source, sql, pg_digests[number], rec["digest"])
            records.setdefault(number, {})[arm] = rec
            write_line(args.out / "queries.jsonl", {str(number): {arm: rec}})
            print(f"{arm} {number}: {rec['status']} p50={rec.get('p50', '-')} "
                  f"rewrites={len(rec['rewrites'])} pg_match={rec.get('pg_digest_match', '-')}", flush=True)
            write_line(args.out / "status.jsonl", {"q": number, "arm": arm, "status": rec["status"],
                                                   "p50": rec.get("p50"), "rewrites": len(rec["rewrites"])})
        duck.close()

    # ---- one counted execution per query through the proxy
    if server is not None and args.samples > 0:
        threads = args.threads[0]
        arm = f"duck{threads}"
        start = time.monotonic_ns()
        duck = connect(args.s3_endpoint, key, secret, threads, port=server.server_port)
        for name, remote in sorted(names.items()):
            bind(duck, name, remote, before[name], args.binding)
        mark, _ = proxy_block(log, 0, cost, start, None, arm, "proxy_setup", "ok")
        for number, source in queries.items():
            sql, _ = rewrite(number, source, extra_rewrites)
            start = time.monotonic_ns()
            outcome = run_query(duck, sql, args.cap)
            time.sleep(0.5)
            rec = records[number][arm]
            rec["counted_status"] = "ok" if not isinstance(outcome[0], str) else outcome[0]
            mark, rec["requests"] = proxy_block(log, mark, cost, start, number, arm, "proxy",
                                                rec["counted_status"])
            write_line(args.out / "queries.jsonl", {str(number): {arm: {"requests": rec["requests"]}}})
            print(f"requests {number}: {rec['requests']}", flush=True)
        start = time.monotonic_ns()
        duck.close()
        server.shutdown()
        server.server_close()
        proxy_block(log, mark, cost, start, None, arm, "proxy_close", "ok")
    if pg is not None:
        pg.close()
    after = snapshots(args.catalog, args.namespace, names)
    estimate = cost.finish()
    moved = [name for name in before if before[name] != after[name]]

    rows = []
    for number, entry in sorted(records.items()):
        for arm, rec in entry.items():
            requests = rec.get("requests", {})
            rows.append(csv_row(
                cohort=args.cohort, q=number, arm=arm, status=rec.get("status", ""),
                seconds=rec.get("p50"), requests=sum(requests.get(k, 0) for k in
                                                      ("head", "whole_get", "range_get", "list")) or None,
                object_bytes=(requests.get("whole_bytes", 0) + requests.get("range_bytes", 0)) or None,
                head=requests.get("head"), whole_get=requests.get("whole_get"),
                range_get=requests.get("range_get"), list_gets=requests.get("list"),
                whole_bytes=requests.get("whole_bytes") or None,
                range_bytes=requests.get("range_bytes") or None,
                rows=rec.get("rows"), digest=rec.get("digest"), samples=len(rec.get("samples", [])),
                workers_planned=str(rec.get("threads", "")),
                sql_sha256=rec["sql_sha256"],
                reason="" if rec.get("status") == "ok" else rec.get("status", "")))
    with open(args.out / f"sweeps-{args.cohort}-duckdb.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]) if rows else ["cohort"])
        writer.writeheader()
        writer.writerows(rows)
    receipt = {"aws_cost": estimate, "engine": "duckdb", "duckdb": duckdb.__version__, "binding": args.binding,
               "bindings": bindings, "cohort": args.cohort, "started_utc": started,
               "source_sha": args.source_sha, "configuration": args.configuration,
               "profile_id": args.profile_id, "s3_endpoint": args.s3_endpoint,
               "extensions": extensions,
               "rewrites": {str(k): v for k, v in {**REWRITES, **extra_rewrites}.items()},
               "pg_sql_unverified": unverified,
               "snapshots_before": before, "snapshots_after": after, "snapshots_moved": moved,
               "options": {k: (re.sub(r"://[^@/]*@", "://", v) if k == "pg_dsn" and isinstance(v, str) else v)
                           for k, v in vars(args).items()},
               "ok": {f"duck{t}": sum(1 for e in records.values()
                                      if e.get(f"duck{t}", {}).get("status") in ("ok", "planned"))
                      for t in args.threads},
               "pg_compared": sorted(q for q, e in records.items()
                                     if any(r.get("pg_digest_match") is not None for r in e.values())),
               "pg_digest_mismatch": sorted(q for q, e in records.items()
                                            if any(r.get("pg_digest_match") is False for r in e.values()))}
    with open(args.out / f"sweep-receipt-{args.cohort}-duckdb.json", "w") as handle:
        json.dump({"receipt": receipt, "queries": {str(k): v for k, v in records.items()}},
                  handle, indent=1, default=str)
    print(f"DUCKDB_SUMMARY cohort={args.cohort} ok={receipt['ok']} "
          f"pg_digest_mismatch={receipt['pg_digest_mismatch']} snapshots_moved={moved}", flush=True)
    return 2 if moved else 0


def pg_reference(path, label, queries):
    """Refuse a different source query. Keep legacy digests explicitly unverified."""
    digests, unverified = {}, []
    if path:
        for line in path.read_text().splitlines():
            for number, entry in json.loads(line).items():
                arm = entry.get(label) if isinstance(entry, dict) else None
                if not isinstance(arm, dict) or arm.get("status", "ok") != "ok" or not arm.get("digest"):
                    continue
                q = int(number)
                if q not in queries:
                    continue
                if q in digests:
                    raise ValueError(f"q{q}: duplicate PostgreSQL reference for {label}")
                if not arm.get("sql_sha256"):
                    unverified.append(q)
                elif arm["sql_sha256"] != hashlib.sha256(queries[q].encode()).hexdigest():
                    raise ValueError(f"q{q}: PostgreSQL source SQL differs from the selected query")
                digests[q] = arm["digest"]
    return digests, unverified


def digest_verdict(rec, number, pg_digests):
    """True or False where PostgreSQL's digest of this query is known and the
    run produced one; None where the comparison did not take place. An unrun
    comparison is never reported as a match."""
    if number in pg_digests and rec.get("digest"):
        return pg_digests[number] == rec["digest"]
    return None


def keep_mismatch(pg, duck, source, sql, pg_digest, duck_digest):
    """The first differing rows of each engine, with the column types each
    returned, so a digest mismatch can be classified."""
    out = {"pg_digest": pg_digest, "duck_digest": duck_digest}
    try:
        cursor = pg.cursor()
        cursor.execute(source)
        left = cursor.fetchall()
        out["pg_column_types"] = [type(v).__name__ for v in (left[0] if left else ())]
        right = duck.execute(sql).fetchall()
        out["duck_column_types"] = [type(v).__name__ for v in (right[0] if right else ())]
        out["replay_digests"] = {"pg": result_digest(left)[1], "duck": rows_digest(right)[1]}
        if out["replay_digests"] != {"pg": pg_digest, "duck": duck_digest}:
            out["error"] = "replay did not reproduce the measured digests"
            return out
        out["pg_rows"], out["duck_rows"] = differing_rows(left, right)
        out["rows"] = {"pg": len(left), "duck": len(right)}
    except Exception as e:          # noqa: BLE001
        out["error"] = str(e)[:200]
    return out


def write_line(path, obj):
    with open(path, "a") as handle:
        handle.write(json.dumps(obj, default=str) + "\n")
        handle.flush()


if __name__ == "__main__":
    raise SystemExit(main())
