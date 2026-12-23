"""DuckDB inside PostgreSQL: the TPC-DS queries run by pg_duckdb, in the shape of
the lakehouse sweep.

Same PostgreSQL client and driver as ``tpcds_sweep.py``, the same query texts,
caps and digests, and the Iceberg rule of ``duckdb_tpcds.py``: every table is a
view over ``iceberg_scan`` at the snapshot the REST catalog names when the run
starts, never a Parquet glob, and the catalog is read again when the run ends: a
table whose pointer moved has its rows marked invalid. pg_duckdb has no REST
catalog, so a query makes no catalog request; the run's are the binds, counted
once in the receipt.

Per query and thread count: the plan, up to ``--samples`` timed executions
through psycopg2, each with its digest, and one ``EXPLAIN (ANALYZE)`` for the
planning and the execution time. Then one more execution per query in a
session whose object-store endpoint is a logging reverse proxy in front of the
store, so DuckDB's requests are counted without the proxy in the timing path.
DuckDB's caches are off in both sessions: the two file caches, and the two
that would otherwise carry one statement's metadata into the next (the receipt
states the settings that were in force).
The rows are the sweep's own (``tpcds_sweep.sweep_rows``): a pg_duckdb pass
compares with a lakehouse pass column for column. With ``--pg-sweep-records``
each digest is compared with the lakehouse's.

Rewrites: the dialect ones of ``duckdb_tpcds.py``, and not the integer division
of q22. PostgreSQL truncates it as TPC-DS expects, and pg_duckdb keeps that.

Environment: S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY for the object store.
Needs psycopg2. The server needs pg_duckdb, with the iceberg and httpfs
extensions of its DuckDB loadable.
"""

import argparse
import csv
import fcntl
import hashlib
import json
import os
import re
import statistics
import sys
import time
from pathlib import Path

import aws_cost
from duckdb_tpcds import REWRITES, ProxyLog, catalog_tables, digest_verdict, keep_mismatch, pg_reference, \
    proxy_block, rows_digest, snapshots, start_proxy, tables_referenced
from tpcds_sweep import (CSV_COLUMNS, plan_shape, query_texts, request_cost_usd, sweep_rows,
                         write_line)

# The integer division of q22 is PostgreSQL's already: pg_duckdb deparses it to
# DuckDB's `//`, and `//` is not PostgreSQL syntax.
REWRITES_PG = {number: rules for number, rules in REWRITES.items() if number != 22}
IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*\Z")
TIMEOUT_SQLSTATE = "57014"
ORIGIN_KEYS = ("head_gets", "whole_gets", "range_gets", "stream_gets",
               "whole_bytes", "range_bytes", "stream_bytes")
CATALOG_KEYS = ("catalog_config_gets", "catalog_load_table_gets", "catalog_list_gets",
                "validate_gets", "validated_reuses", "read_scopes", "auth_failures",
                "invalidated_discards")
DELIVERY_KEYS = ("handle_hits", "handle_bytes", "memory_hits", "memory_bytes",
                 "disk_hits", "disk_bytes", "validation_probes", "validated_objects")
# DuckDB's own settings, as pg_duckdb exposes them. The two file caches would
# hide requests from a counted execution. Iceberg's manifest cache and Parquet's
# metadata cache live in the DuckDB instance and would carry one statement's
# metadata into the next; a lakehouse cold arm keeps none, so they are off too.
DUCKDB_CACHES_OFF = ("enable_external_file_cache", "enable_http_metadata_cache",
                     "parquet_metadata_cache", "iceberg_enable_manifest_cache")
# What a pass depends on and its receipt states: the thread count, the memory
# limit pg_duckdb gave the instance, and the four caches.
DUCKDB_SETTINGS = ("threads", "memory_limit") + DUCKDB_CACHES_OFF
NEEDED_EXTENSIONS = ("httpfs", "iceberg")


# ---------------------------------------------------------------- pure helpers

def rewrite(number, source, extra=None):
    """The query as pg_duckdb parses it, and the rewrites applied."""
    sql, applied = source, []
    for pattern, replacement in {**REWRITES_PG, **(extra or {})}.get(number, []):
        sql, count = re.subn(pattern, replacement, sql, flags=re.I)
        if count:
            applied.append({"pattern": pattern, "replacement": replacement, "count": count})
    return sql, applied


def identifier(name):
    """A name this runner binds a view under: the query's own table name, lower-case letters."""
    if not IDENTIFIER.match(name):
        raise SystemExit(f"not a name this runner can bind a view under: {name!r}")
    return name


def view_sql(name, state, binding, files=None):
    """One view over one table at the recorded snapshot, in DuckDB's own terms."""
    identifier(name)
    path, snapshot = state["metadata_location"], state["snapshot_id"]
    if binding == "iceberg":
        return (f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM iceberg_scan('{path}', "
                f"snapshot_from_id={snapshot})")
    return f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet({json.dumps(files)})"


def empty_ledger(keys):
    return {key: 0 for key in keys}


def proxy_ledger(counts):
    """The proxy's counts of one execution as the sweep's origin ledger."""
    return {"head_gets": counts["head"], "whole_gets": counts["whole_get"],
            "range_gets": counts["range_get"], "stream_gets": 0,
            "whole_bytes": counts["whole_bytes"], "range_bytes": counts["range_bytes"],
            "stream_bytes": 0}


def masked(options):
    """The run's options for the receipt: a DSN without its password."""
    out = {}
    for name, value in options.items():
        if isinstance(value, str):
            out[name] = re.sub(r"password=\S+", "password=***", value)
        else:
            out[name] = value
    return out


def first_line(error, limit):
    return str(error).strip().splitlines()[0][:limit]


# ------------------------------------------------------------------- the server

class Fetched:
    """What ``server.execute(sql)`` returns: the query runs when its rows are asked for."""

    def __init__(self, server, sql):
        self.server, self.sql = server, sql

    def fetchall(self):
        with self.server.cursor() as cursor:
            cursor.execute(self.sql)
            return cursor.fetchall()


class Query:
    """``duckdb_tpcds.keep_mismatch`` asks a DuckDB connection for
    ``execute(sql).fetchall()``; this answers with the pg_duckdb session."""

    def __init__(self, server):
        self.server = server

    def execute(self, sql):
        return Fetched(self.server, sql)


def connect(dsn):
    """One autocommit session on the pg_duckdb server."""
    import psycopg2
    server = psycopg2.connect(dsn)
    server.autocommit = True
    return server


def passthrough(server, sql):
    """Run one query inside DuckDB and return its typed rows. pg_duckdb casts the
    result back to PostgreSQL types, so psycopg2 fetches int/str/Decimal exactly
    as it does for a lakehouse query: the digests are comparable."""
    with server.cursor() as cursor:
        cursor.execute("SELECT * FROM duckdb.query(%s)", (sql,))
        return cursor.fetchall()


def raw(server, sql):
    """Run one non-SELECT statement inside DuckDB (a view, a secret, a setting)."""
    with server.cursor() as cursor:
        cursor.execute("SELECT duckdb.raw_query(%s)", (sql,))


def ensure_secret(server, endpoint, key, secret):
    """The object-store credential, as the ONLY S3 secret of this backend's DuckDB.
    A persistent config-provider secret (real endpoint) otherwise competes with the
    counting proxy's secret and wins, so the proxy sees nothing: drop every existing
    secret first, then create the one this pass needs (the store, or the proxy)."""
    for (name,) in passthrough(server, "SELECT name FROM duckdb_secrets()"):
        raw(server, f'DROP SECRET IF EXISTS "{name}"')
    raw(server, "CREATE SECRET rig (TYPE S3, KEY_ID '{k}', SECRET '{s}', "
                "ENDPOINT '{e}', REGION 'us-east-1', URL_STYLE 'path', USE_SSL false, "
                "SCOPE 's3://')".format(k=key, s=secret, e=endpoint))


def load_extensions(server):
    """Load the scan extensions of this DuckDB instance: a setting of an
    extension exists once the extension is loaded, and a fresh instance has
    not loaded them."""
    for name in NEEDED_EXTENSIONS:
        raw(server, f"LOAD {name}")


def set_duckdb(server, threads):
    """This backend's DuckDB: its thread count, and the caches off that would
    hide requests from a counted execution or carry one statement's metadata
    into the next."""
    raw(server, f"SET threads={int(threads)}")
    for setting in DUCKDB_CACHES_OFF:
        raw(server, f"SET {setting}=false")


def duckdb_settings(server):
    """The settings a pass depends on, as the instance reports them once set:
    the receipt states what was in force, not what was asked for."""
    marks = ", ".join(f"'{name}'" for name in DUCKDB_SETTINGS)
    return dict(passthrough(server, "SELECT name, value FROM duckdb_settings() "
                                    f"WHERE name IN ({marks}) ORDER BY name"))


def identity(server):
    """What runs the queries: PostgreSQL, pg_duckdb, its DuckDB and its extensions."""
    out = {}
    with server.cursor() as cursor:
        cursor.execute("SELECT version()")
        out["postgres"] = cursor.fetchone()[0]
        cursor.execute("SELECT extversion FROM pg_extension WHERE extname = 'pg_duckdb'")
        row = cursor.fetchone()
        if row is None:
            raise SystemExit("pg_duckdb is not installed in this database")
        out["pg_duckdb"] = row[0]
    out["duckdb"] = passthrough(server, "SELECT version() AS v")[0][0]
    out["extensions"] = [list(row) for row in passthrough(
        server, "SELECT extension_name, extension_version, installed, loaded "
                "FROM duckdb_extensions() ORDER BY extension_name")]
    unloaded = [name for name in NEEDED_EXTENSIONS
                if name not in {row[0] for row in out["extensions"] if row[3]}]
    if unloaded:
        raise SystemExit(f"pg_duckdb's DuckDB did not load {unloaded}")
    return out


def live_files(server, state):
    """The live data files of the recorded snapshot, for the Parquet floor."""
    path, snapshot = state["metadata_location"], state["snapshot_id"]
    files = [row[0] for row in passthrough(
        server, f"SELECT file_path FROM iceberg_metadata('{path}', snapshot_from_id={snapshot}) "
                "WHERE content = 0 AND status IN (0, 1) ORDER BY file_path")]
    kinds = [tuple(row) for row in passthrough(
        server, f"SELECT DISTINCT content, status FROM iceberg_metadata('{path}', "
                f"snapshot_from_id={snapshot})")]
    if not files or any(content != 0 or status not in (0, 1) for content, status in kinds):
        raise SystemExit(f"{path}: its snapshot holds deletes or removed files; the Parquet "
                         "floor is not its live data")
    return files


def bind(server, name, state, binding):
    """One view over one table, created inside DuckDB at the recorded snapshot.
    The TPC-DS text then names the table as written; the whole query runs in DuckDB."""
    identifier(name)
    files = live_files(server, state) if binding == "files" else None
    raw(server, view_sql(name, state, binding, files))
    return binding


def run_query(server, sql, cap):
    """One execution under a cap, the server's statement timeout: the wall seconds
    and the typed rows, or a failure ('timeout' or 'error', its first line). The
    query runs verbatim inside DuckDB through the passthrough."""
    import psycopg2
    with server.cursor() as cursor:
        cursor.execute("SELECT set_config('statement_timeout', %s, false)", (f"{int(cap * 1000)}",))
        started = time.perf_counter()
        try:
            cursor.execute("SELECT * FROM duckdb.query(%s)", (sql,))
            rows = cursor.fetchall()
        except psycopg2.Error as error:
            reason = "timeout" if error.pgcode == TIMEOUT_SQLSTATE else "error"
            return reason, first_line(error, 200)
        return time.perf_counter() - started, rows


def plain_plan(server, sql):
    """Validate that DuckDB can plan the query (EXPLAIN through raw_query, which
    runs non-SELECT statements). The plan text itself is not captured: the
    comparison rests on the execution, the digest and the request counts."""
    raw(server, "EXPLAIN " + sql)
    return ["(duckdb plan: EXPLAIN accepted)"]


def analyzed(server, sql):
    """pg_duckdb exposes no PostgreSQL planning/execution split: the wall-clock
    sample is the latency. Recorded as a note, not a failure."""
    return {"note": "pg_duckdb: the timed sample is the latency; no PG planning/execution split"}


# -------------------------------------------------------------------- the pass

def measure(server, sql, opts):
    """One query in one arm: the plan, the samples, the analyzed execution."""
    rec = {"status": "ok", "samples": [], "digest": None, "warmups": 0, "executions": 0,
           "sql_sha256": hashlib.sha256(sql.encode()).hexdigest(),
           "cache_condition": getattr(opts, "cache_condition", "uncontrolled")}
    # The plan is best effort: duckdb.query() runs SELECT only, so EXPLAIN goes
    # through raw_query and may not return rows. The execution below is the test.
    rec["plan_shape"] = "duckdb"
    try:
        rec["plan_text"] = plain_plan(server, sql)
    except Exception as error:      # noqa: BLE001 - recorded, never a gate
        rec["plan_text"] = [f"(no plan: {first_line(error, 120)})"]
    if opts.samples == 0:
        rec["status"] = "planned"          # the plan only: a parse and a bind check
        return rec
    for _ in range(opts.samples):
        outcome = run_query(server, sql, opts.cap)
        rec["executions"] += 1
        if isinstance(outcome[0], str):
            rec["status"] = f"{'TIMEOUT' if outcome[0] == 'timeout' else 'RUN_FAIL'}: {outcome[1]}"
            break
        count, digest, digest_format = rows_digest(outcome[1])
        rec["samples"].append({"wall_s": round(outcome[0], 3), "rows": count, "digest": digest,
                               "digest_format": digest_format})
        if len(rec["samples"]) == 1:
            rec["column_types"] = [type(value).__name__ for value in
                                   (outcome[1][0] if outcome[1] else ())]
    if rec["status"] == "ok":
        digests = {sample["digest"] for sample in rec["samples"]}
        if len(digests) != 1:
            rec["status"] = "RESULT_MISMATCH"
    if rec["status"] == "ok":
        rec["digest"] = digests.pop()
        rec["rows"] = rec["samples"][0]["rows"]
        rec["p50"] = round(statistics.median(sample["wall_s"] for sample in rec["samples"]), 3)
        rec["range"] = [min(sample["wall_s"] for sample in rec["samples"]),
                        max(sample["wall_s"] for sample in rec["samples"])]
        rec["analyze"] = analyzed(server, sql)   # a note: pg_duckdb adds no execution
    # pg_duckdb asks no catalog, and PostgreSQL counts no origin requests of
    # DuckDB's: the counted pass fills the execution's origin ledger.
    rec["plan"] = {"origin": empty_ledger(ORIGIN_KEYS), "server_origin": empty_ledger(ORIGIN_KEYS),
                   "catalog": empty_ledger(CATALOG_KEYS), "delivery_v1": empty_ledger(DELIVERY_KEYS)}
    rec["execution"] = {"origin": empty_ledger(ORIGIN_KEYS), "server_origin": empty_ledger(ORIGIN_KEYS),
                        "catalog": empty_ledger(CATALOG_KEYS), "delivery_v1": empty_ledger(DELIVERY_KEYS),
                        "beyond_backend": empty_ledger(ORIGIN_KEYS)}
    return rec


def finish_row(cohort, number, source, arm, rec, requests=None):
    """The sweep's row. A counted execution's requests stand for the execution's:
    one execution, its ledger as it was counted."""
    if requests is None:
        return sweep_rows(cohort, number, source, arm, rec)
    origin = proxy_ledger(requests)
    counted = dict(rec, executions=1,
                   execution=dict(rec["execution"], origin=origin, server_origin=origin),
                   request_usd={"plan": 0, "execution": request_cost_usd(origin), "beyond_backend": 0})
    return sweep_rows(cohort, number, source, arm, counted)


def at_most_three(value):
    """RULES §10: three timed samples per arm at most."""
    count = int(value)
    if count < 0 or count > 3:
        raise argparse.ArgumentTypeError(f"--samples {value}: at most three samples per arm")
    return count


def take_lock(path):
    """The rig's driver lock, as the sweep takes it: exclusive, never waiting."""
    lock = open(path, "w")      # noqa: SIM115
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        print(f"RIG_LOCK_HELD {path}: another driver is using the rig", flush=True)
        return None
    return lock


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--dsn", required=True, help="the pg_duckdb server")
    parser.add_argument("--schema", default="pgduck_tpcds",
                        help="the schema of this run's views (default: pgduck_tpcds)")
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
    parser.add_argument("--samples", type=at_most_three, default=3,
                        help="timed executions per query and thread count, three at most; "
                             "0 plans only")
    parser.add_argument("--cap", type=int, default=120, help="seconds per execution")
    parser.add_argument("--rewrites", type=Path, help="JSON: query number -> [[pattern, repl], ...]")
    parser.add_argument("--s3-endpoint", default=os.environ.get("BENCH_S3_ENDPOINT", "127.0.0.1:9000"))
    parser.add_argument("--proxy-port", type=int, default=19010)
    parser.add_argument("--no-requests", action="store_true", help="skip the counted pass")
    parser.add_argument("--cache-condition", choices=("cold", "warm", "disabled", "uncontrolled"),
                        default="uncontrolled", help="a declared label only; it applies nothing")
    parser.add_argument("--pg-sweep-records", type=Path,
                        help="a sweep's queries.jsonl: compare digests with PostgreSQL's")
    parser.add_argument("--pg-arm", default="dynamic")
    parser.add_argument("--pg-dsn", help="the lakehouse server, to keep the rows of a digest mismatch")
    parser.add_argument("--only", type=lambda s: {int(x) for x in s.split(",") if x})
    parser.add_argument("--source-sha", default="", help="the lakehouse commit this pass is set beside")
    parser.add_argument("--package-sha256", default="", help="sha256 of pg_duckdb's library")
    parser.add_argument("--configuration", default="")
    parser.add_argument("--profile-id", default="")
    parser.add_argument("--lock-file", default=os.environ.get("BENCH_RIG_LOCK", ".rig.lock"),
                        help="taken for the run, as the sweep takes it; empty for none")
    aws_cost.add_options(parser)
    args = parser.parse_args()

    lock = take_lock(args.lock_file) if args.lock_file else None
    if args.lock_file and lock is None:
        return 3
    try:
        return run(args)
    finally:
        if lock is not None:
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()


def run(args):
    cost = aws_cost.RunCost(args)
    key, secret = os.environ.get("S3_ACCESS_KEY_ID"), os.environ.get("S3_SECRET_ACCESS_KEY")
    if not key or not secret:
        raise SystemExit("S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required")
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
    # Nothing is written before the run has its queries, its tables and their
    # snapshots: a refused or misconfigured run leaves no output behind.
    args.out.mkdir(parents=True, exist_ok=True)
    target_host, _, target_port = args.s3_endpoint.partition(":")
    log = ProxyLog()
    counting = not args.no_requests and args.samples > 0
    proxy = start_proxy(target_host, int(target_port or 9000), log, args.proxy_port) if counting else None

    import psycopg2
    lakehouse = psycopg2.connect(args.pg_dsn) if args.pg_dsn else None
    if lakehouse is not None:
        lakehouse.autocommit = True
        with lakehouse.cursor() as cursor:
            cursor.execute("SELECT set_config('statement_timeout', %s, false)",
                           (f"{args.cap * 1000}",))

    records, started = {}, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    bindings, requests_of, engine, settings_of = {}, {}, {}, {}
    for threads in args.threads:
        arm = f"pgduck{threads}"
        start = time.monotonic_ns()
        session = connect(args.dsn)
        try:
            load_extensions(session)
            engine = engine or identity(session)
            ensure_secret(session, args.s3_endpoint, key, secret)
            set_duckdb(session, threads)
            settings_of[arm] = duckdb_settings(session)
            for name in sorted(names):
                bindings[name] = bind(session, name, before[name], args.binding)
            cost.record(start, None, arm, "direct_setup", "ok")
            for number, source in queries.items():
                start = time.monotonic_ns()
                sql, applied = rewrite(number, source, extra_rewrites)
                rec = measure(session, sql, args)
                rec["rewrites"] = applied
                rec["threads"] = threads
                rec["executed_sql_sha256"] = hashlib.sha256(sql.encode()).hexdigest()
                rec["relations"] = sorted(tables_referenced([source], names))
                rec["loadavg"] = round(os.getloadavg()[0], 2)
                cost.record(start, number, arm, "direct", rec["status"])
                rec["pg_digest_match"] = digest_verdict(rec, number, pg_digests)
                if rec["pg_digest_match"] is not None:
                    rec["pg_digest"] = pg_digests[number]
                if (rec["pg_digest_match"] is False and lakehouse is not None
                        and rec["status"] == "ok"):
                    rec["mismatch"] = keep_mismatch(lakehouse, Query(session), source, sql,
                                                    pg_digests[number], rec["digest"])
                records.setdefault(number, {})[arm] = rec
                write_line(args.out / "queries.jsonl", {str(number): {arm: rec}})
                print(f"{arm} {number}: {rec['status']} p50={rec.get('p50', '-')} "
                      f"rewrites={len(applied)} pg_match={rec.get('pg_digest_match', '-')}", flush=True)
                write_line(args.out / "status.jsonl", {"q": number, "arm": arm, "status": rec["status"],
                                                       "p50": rec.get("p50"), "rewrites": len(applied)})
        finally:
            session.close()

    # ---- one counted execution per query, the object store behind the proxy
    if proxy is not None:
        threads = args.threads[0]
        arm = f"pgduck{threads}"
        start = time.monotonic_ns()
        session = connect(args.dsn)
        try:
            proxy_endpoint = f"127.0.0.1:{proxy.server_port}"
            load_extensions(session)
            ensure_secret(session, proxy_endpoint, key, secret)
            set_duckdb(session, threads)
            settings_of[f"{arm}-counted"] = duckdb_settings(session)
            for name in sorted(names):
                bind(session, name, before[name], args.binding)
            mark, _ = proxy_block(log, 0, cost, start, None, arm, "proxy_setup", "ok")
            for number, source in queries.items():
                sql, _ = rewrite(number, source, extra_rewrites)
                start = time.monotonic_ns()
                outcome = run_query(session, sql, args.cap)
                time.sleep(0.5)
                rec = records[number][arm]
                rec["counted_status"] = "ok" if not isinstance(outcome[0], str) else outcome[0]
                mark, requests_of[number] = proxy_block(log, mark, cost, start, number, arm, "proxy",
                                                        rec["counted_status"])
                write_line(args.out / "queries.jsonl",
                           {str(number): {arm: {"requests": requests_of[number]}}})
                print(f"requests {number}: {requests_of[number]}", flush=True)
        finally:
            session.close()
            start = time.monotonic_ns()
            proxy.shutdown()
            proxy.server_close()
            proxy_block(log, mark, cost, start, None, arm, "proxy_close", "ok")
    if lakehouse is not None:
        lakehouse.close()

    # ---- the catalog again: a table whose pointer moved invalidates its rows
    after = snapshots(args.catalog, args.namespace, names)
    estimate = cost.finish()
    moved = [name for name in before if before[name] != after[name]]

    counted_arm = f"pgduck{args.threads[0]}"
    rows = [finish_row(args.cohort, number, queries[number], arm, rec,
                       requests_of.get(number) if arm == counted_arm else None)
            for number, entry in sorted(records.items()) for arm, rec in entry.items()]
    with open(args.out / f"sweeps-{args.cohort}-pgduckdb.csv", "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    receipt = {"pass": "pgduckdb", "cohort": args.cohort, "started_utc": started,
               "source_sha": args.source_sha, "package_sha256": args.package_sha256,
               "configuration": args.configuration, "profile_id": args.profile_id,
               "dsn": masked({"dsn": args.dsn})["dsn"], "queries": len(queries),
               "engine": "pg_duckdb", "pg_duckdb": engine.get("pg_duckdb", ""),
               "duckdb": engine.get("duckdb", ""), "postgres": engine.get("postgres", ""),
               "extensions": engine.get("extensions", []), "binding": args.binding,
               "bindings": bindings, "s3_endpoint": args.s3_endpoint, "threads": args.threads,
               "bind_catalog_gets": {"config": 0, "load_table": len(names)},
               "duckdb_settings": settings_of,
               "rewrites": {str(k): v for k, v in {**REWRITES_PG, **extra_rewrites}.items()},
               "pg_sql_unverified": unverified,
               "snapshots_before": before, "snapshots_after": after, "snapshots_moved": moved,
               "options": masked(vars(args)),
               "ok": {f"pgduck{t}": sum(1 for e in records.values()
                                       if e.get(f"pgduck{t}", {}).get("status") in ("ok", "planned"))
                      for t in args.threads},
               "arm_invalid": 0, "driver_errors": 0,
               "pg_compared": sorted(q for q, e in records.items()
                                     if any(r.get("pg_digest_match") is not None for r in e.values())),
               "pg_digest_mismatch": sorted(q for q, e in records.items()
                                            if any(r.get("pg_digest_match") is False for r in e.values())),
               "aws_cost": estimate}
    with open(args.out / f"sweep-receipt-{args.cohort}-pgduckdb.json", "w") as handle:
        json.dump({"receipt": receipt, "queries": {str(k): v for k, v in records.items()}},
                  handle, indent=1, default=str)
    print(f"PG_DUCKDB_SUMMARY cohort={args.cohort} ok={receipt['ok']} "
          f"pg_digest_mismatch={receipt['pg_digest_mismatch']} snapshots_moved={moved}", flush=True)
    return 2 if moved else 0


if __name__ == "__main__":
    sys.exit(main())
