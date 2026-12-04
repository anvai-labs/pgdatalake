"""Collect correctness-qualified timings for the shipped TPC-DS canaries."""

import hashlib
import json
import re
import statistics
import time
from contextlib import closing
from datetime import date
from decimal import Decimal
from pathlib import Path
from uuid import UUID

TPCDS_TABLES = {
    "catalog_sales", "customer", "date_dim", "item", "store", "store_returns",
    "store_sales", "web_sales",
}
TPCDS_IO_TABLES = (TPCDS_TABLES - {"item"}) | {
    "customer_address", "customer_demographics", "reason",
}
TPCDS_PULLUP_SET = ("query35",)
TPCDS_PULLUP_COLUMNS = {
    "catalog_sales": ("cs_ext_discount_amt", "cs_item_sk", "cs_sold_date_sk"),
    "date_dim": ("d_date", "d_date_sk"),
    "item": ("i_item_sk", "i_manufact_id"),
}
TPCDS_PINNED_SETS = {
    "q1-q3": ("query1", "query2", "query3"),
    "q1-q9-q10": ("query1", "query9", "query10"),
    "q35-pullup": TPCDS_PULLUP_SET,
}
SERVER_OPTIONS = {"endpoint", "warehouse", "catalog_prefix", "expected_table_uuid",
                  "storage_root", "s3_endpoint", "s3_region"}


def result_digest(rows):
    """Hash sorted rows with their multiplicities and decoded scalar types."""
    def encode(value):
        if type(value) is date:
            return {"date": value.isoformat()}
        if isinstance(value, Decimal) and value.is_finite():
            number = format(value, "f") if value else "0"
            if "." in number:
                number = number.rstrip("0").rstrip(".")
            return {"numeric": number}
        raise TypeError(f"Unsupported result type: {type(value).__name__}")

    def row_bytes(row):
        if not isinstance(row, (list, tuple)):
            raise TypeError(f"Expected a row sequence, received {type(row).__name__}")
        values = [value if value is None or type(value) in (bool, int, float, str)
                  else encode(value) for value in row]
        return json.dumps(values, ensure_ascii=False, separators=(",", ":"),
                          allow_nan=False).encode("utf-8")

    lines = sorted(row_bytes(row) for row in rows)
    digest = hashlib.sha256()
    for line in lines:
        digest.update(line + b"\n")
    return len(lines), digest.hexdigest()


def compare_result(expected, rows):
    count, digest = result_digest(rows)
    matches = count == expected["row_count"] and digest == expected["sha256"]
    return {"status": "PASS" if matches else "RESULT_MISMATCH",
            "row_count": count, "sha256": digest}


def verify_attachments(expected, actual):
    for name, target in expected.items():
        if actual.get(name) != target:
            raise ValueError(f"{name}: attachment differs from the oracle locator, pin or server binding")


def summarize_samples(samples):
    elapsed = sorted(s["elapsed_seconds"] for s in samples if s["status"] == "PASS")
    n = len(elapsed)
    complete = n == len(samples)
    return {
        "attempts": len(samples), "matches": n,
        "median_seconds": statistics.median(elapsed) if complete and n >= 5 else None,
        "p95_seconds": elapsed[(95 * n + 99) // 100 - 1] if complete and n >= 100 else None,
        "p99_seconds": elapsed[(99 * n + 99) // 100 - 1] if complete and n >= 100 else None,
    }


def load_oracle(path, query_names, query_dir):
    data = json.loads(Path(path).read_text())
    if (type(data["version"]) is not int or data["version"] != 1
            or not all(isinstance(data[key], str) and data[key].strip()
                       for key in ("reference_engine", "dataset"))):
        raise ValueError("Expected v1 with a reference engine and dataset")
    selected_queries = set(query_names)
    if selected_queries == set(TPCDS_PULLUP_SET):
        expected_tables = set(TPCDS_PULLUP_COLUMNS)
    elif selected_queries == set(TPCDS_PINNED_SETS["q1-q9-q10"]):
        expected_tables = TPCDS_IO_TABLES
    else:
        expected_tables = TPCDS_TABLES
    actual_tables = set(data["tables"])
    if actual_tables != expected_tables:
        missing = sorted(expected_tables - actual_tables)
        extra = sorted(actual_tables - expected_tables)
        raise ValueError(f"Oracle table set does not match the workload (missing {missing}, extra {extra})")
    if set(data["queries"]) != selected_queries:
        raise ValueError("Oracle must cover the exact selected query set")
    for name, target in data["tables"].items():
        pin = target["snapshot_id"]
        if (set(target) != {"table", "snapshot_id", "server"} or not isinstance(target["table"], str)
                or not target["table"].strip() or not isinstance(pin, str)
                or not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", pin)
                or not -(2**63) <= int(pin) < 2**63):
            raise ValueError(f"{name}: expected a catalog locator and canonical Iceberg snapshot ID")
        server = target["server"]
        if (set(server) != SERVER_OPTIONS
                or any(not isinstance(v, str) or (not v and k != "catalog_prefix")
                       for k, v in server.items())
                or str(UUID(server["expected_table_uuid"])) != server["expected_table_uuid"]):
            raise ValueError(f"{name}: expected a canonical bound REST/S3 server")
    queries = {}
    for name, expected in data["queries"].items():
        raw = (Path(query_dir) / f"{name}.sql").read_bytes()
        if (set(expected) != {"sql_sha256", "row_count", "sha256"}
                or hashlib.sha256(raw).hexdigest() != expected["sql_sha256"]):
            raise ValueError(f"{name}: query differs from reference SQL")
        if type(expected["row_count"]) is not int or expected["row_count"] < 0:
            raise ValueError(f"{name}: invalid expected row count")
        if not re.fullmatch(r"[0-9a-f]{64}", expected["sha256"]):
            raise ValueError(f"{name}: invalid reference result digest")
        queries[name] = raw.decode("utf-8")
    return {key: data[key] for key in ("version", "reference_engine", "dataset", "tables", "queries")}, queries


def preflight(cur, schema, tables, timeout):
    from psycopg2 import sql

    cur.execute(sql.SQL("SET LOCAL search_path TO pg_catalog, {}, pg_temp").format(
        sql.Identifier(schema)))
    cur.execute("SELECT set_config('statement_timeout', %s, true)", (f"{timeout}s",))

    # PREPARE parses and analyzes, taking relation locks without initializing
    # an FDW executor. Deallocation leaves the locks held by this transaction.
    for name in sorted(tables):
        cur.execute(sql.SQL("PREPARE pin_preflight AS SELECT 1 FROM ONLY {}").format(
            sql.Identifier(schema, name)))
        cur.execute("DEALLOCATE pin_preflight")
    cur.execute("""
        SELECT c.relname, t.ftoptions, s.srvoptions
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_foreign_table t ON t.ftrelid = c.oid
        JOIN pg_foreign_server s ON s.oid = t.ftserver
        JOIN pg_foreign_data_wrapper w ON w.oid = s.srvfdw
        WHERE n.nspname = %s AND c.relname = ANY(%s)
          AND NOT c.relhassubclass
          AND w.fdwhandler = 'lakehouse.lakehouse_fdw_handler()'::regprocedure
    """, (schema, sorted(tables)))
    actual = {}
    for name, table_options, server_options in cur.fetchall():
        table = dict(option.split("=", 1) for option in table_options or [])
        server = dict(option.split("=", 1) for option in server_options or [])
        actual[name] = {"table": table.get("table"), "snapshot_id": table.get("snapshot_id"),
                        "server": {key: server.get(key) for key in SERVER_OPTIONS}}
    verify_attachments(tables, actual)


def attempt(cur, query, expected):
    from psycopg2 import Error

    cur.execute("SAVEPOINT benchmark_attempt")
    started = time.perf_counter()
    try:
        cur.execute(query)
        rows = cur.fetchall()
        elapsed = time.perf_counter() - started
    except Error as exc:
        elapsed = time.perf_counter() - started
        canceled = exc.pgcode == "57014"
        timed_out = canceled and exc.diag.message_primary == "canceling statement due to statement timeout"
        status = "TIMEOUT" if timed_out else "CANCELED" if canceled else "ERROR"
        result = {"status": status,
                  "sqlstate": exc.pgcode, "elapsed_seconds": elapsed}
        if not cur.connection.closed:
            try:
                cur.execute("ROLLBACK TO SAVEPOINT benchmark_attempt")
                cur.execute("RELEASE SAVEPOINT benchmark_attempt")
            except Error as cleanup:
                result["cleanup_error"] = {"sqlstate": cleanup.pgcode}
        return result
    try:
        result = compare_result(expected, rows)
    except (ValueError, TypeError) as exc:
        result = {"status": "RESULT_ENCODING_ERROR", "detail": str(exc)}
    try:
        cur.execute("RELEASE SAVEPOINT benchmark_attempt")
    except Error as cleanup:
        result["observed_status"] = result["status"]
        result["status"] = "CLEANUP_ERROR"
        result["cleanup_error"] = {"sqlstate": cleanup.pgcode}
    result["elapsed_seconds"] = elapsed
    return result



def collect_pullup_statistics(cur, schema):
    """Record the local estimates and statistics available to this role."""
    cur.execute("""
        SELECT c.relname, c.reltuples, c.relpages, a.attname, s.attname IS NOT NULL,
               s.n_distinct, s.null_frac, s.avg_width
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        LEFT JOIN pg_stats s ON s.schemaname = n.nspname AND s.tablename = c.relname
                           AND s.attname = a.attname AND NOT s.inherited
        WHERE n.nspname = %s AND c.relname = ANY(%s)
        ORDER BY c.relname, a.attname
    """, (schema, list(TPCDS_PULLUP_COLUMNS)))
    tables = {}
    for table, reltuples, relpages, column, present, ndistinct, null_frac, avg_width in cur.fetchall():
        if column in TPCDS_PULLUP_COLUMNS[table]:
            stats = tables.setdefault(table, {"reltuples": reltuples, "relpages": relpages, "columns": {}})
            stats["columns"][column] = {"visible": present, "n_distinct": ndistinct,
                                        "null_frac": null_frac, "avg_width": avg_width}
    for table, columns in TPCDS_PULLUP_COLUMNS.items():
        if tables.get(table, {}).get("columns", {}).keys() != set(columns):
            raise ValueError(f"{table}: missing columns required for q35 qualification")
    return tables


def plan_nodes(node, *, row_inputs_only=False):
    yield node
    for child in node.get("Plans", ()):
        if not row_inputs_only or child.get("Parent Relationship") not in ("InitPlan", "SubPlan"):
            yield from plan_nodes(child, row_inputs_only=row_inputs_only)


def q35_inner_average(node):
    def expression(text):
        # The fixture uses plain identifiers. EXPLAIN may quote them.
        return "".join(text.replace('"', "").split())

    if node.get("Node Type") != "Aggregate":
        return False
    # InitPlans and SubPlans may scan either table without feeding rows to AVG.
    inputs = list(plan_nodes(node, row_inputs_only=True))
    scans = [child for child in inputs if child.get("Node Type") == "Foreign Scan"]
    if sorted(scan.get("Relation Name", "") for scan in scans) != ["catalog_sales", "date_dim"]:
        return False
    sales, date = sorted(scans, key=lambda scan: scan["Relation Name"])
    sales_alias = sales.get("Alias", "catalog_sales")
    date_alias = date.get("Alias", "date_dim")
    sales_key, date_key = f"{sales_alias}.cs_sold_date_sk", f"{date_alias}.d_date_sk"
    equalities = {f"{sales_key}={date_key}", f"{date_key}={sales_key}"}
    for join in inputs:
        if join.get("Join Type") != "Inner":
            continue
        sides = {child["Parent Relationship"]: list(plan_nodes(child, row_inputs_only=True))
                 for child in join.get("Plans", ()) if child.get("Parent Relationship") in ("Outer", "Inner")}
        outer, inner = sides.get("Outer", ()), sides.get("Inner", ())
        if (sales in outer and date in inner) or (sales in inner and date in outer):
            if any(expression(join.get(key, "")).strip("()") in equalities
                   for key in ("Hash Cond", "Merge Cond", "Join Filter")):
                break
    else:
        return False
    # VERBOSE prints the alias of the actual sales scan, even when the wrapper is pruned.
    grouped_keys = [expression(key) for key in node.get("Group Key", ())]
    return (grouped_keys in ([], [f"{sales_alias}.cs_item_sk"])
            and any(f"avg({sales_alias}.cs_ext_discount_amt)" in expression(value)
                    for value in node.get("Output", ())))


def collect_pullup_samples(cur, query, expected, samples, warmup, record, *, capture_origin):
    """Collect paired q35 observations. The caller holds the preflight transaction."""
    def set_mode(mode):
        cur.execute("SET LOCAL lakehouse.agg_pullup = %s", (mode,))
        cur.execute("SELECT pg_backend_pid(), current_setting('lakehouse.agg_pullup')")
        pid, observed_mode = cur.fetchone()
        if observed_mode != mode or pid != record.setdefault("backend_pid", pid):
            raise ValueError("backend or effective pullup mode changed during q35 qualification")

    def record_plan(mode, arm, analyze=False):
        options = "ANALYZE, TIMING OFF, " if analyze else ""
        cur.execute(f"EXPLAIN ({options}COSTS, SETTINGS, VERBOSE, FORMAT JSON) " + query)
        (plan,) = cur.fetchone()
        arm["analyzed_plan" if analyze else "plan"] = plan
        root = plan[0]["Plan"]
        subplans = [node for node in plan_nodes(root) if node.get("Parent Relationship") == "SubPlan"]
        grouped = [node for node in plan_nodes(root, row_inputs_only=True) if node.get("Group Key")
                   and node.get("Partial Mode") != "Partial" and q35_inner_average(node)]
        if mode == "on" and (len(grouped) != 1 or subplans):
            raise ValueError("q35 pullup on: expected the grouped aggregate over both inputs without a SubPlan")
        if mode == "off" and (grouped or len(subplans) != 1 or not q35_inner_average(subplans[0])):
            raise ValueError("q35 pullup off: expected the correlated SubPlan over both inputs")

    record.update(status="FAIL", arms={mode: {"samples": []} for mode in ("off", "on")},
                  origin_counters="storage_operations" if capture_origin else "unavailable")
    arms = record["arms"]
    for mode, arm in arms.items():
        set_mode(mode)
        record_plan(mode, arm)

    for index in range(-int(warmup), samples):
        for mode in (("on", "off") if index % 2 else ("off", "on")):
            arm = arms[mode]
            set_mode(mode)
            if capture_origin:
                cur.execute("SELECT lakehouse.origin_stats_reset()")
            sample = attempt(cur, query, expected)
            if index < 0:
                arm["warmup"] = sample
            else:
                arm["samples"].append(sample)
            if sample["status"] != "PASS":
                return
            if capture_origin:
                cur.execute("SELECT to_jsonb(s) FROM lakehouse.origin_stats() AS s")
                (sample["origin"],) = cur.fetchone()

    for mode, arm in arms.items():
        set_mode(mode)
        record_plan(mode, arm, analyze=True)
    for arm in arms.values():
        arm["summary"] = summarize_samples(arm["samples"])
    record["status"] = "PASS"


def run_pinned(connect, args, query_names, database_error):
    # Reserve a fresh destination even if loading the oracle or connecting fails.
    with Path(args.receipt).open("x") as output:
        return write_receipt(connect, args, query_names, database_error, output)


def write_receipt(connect, args, query_names, database_error, output):
    receipt = {
        "version": 1, "status": "FAIL", "source_sha": args.source_sha,
        "package_sha256": args.package_sha256, "configuration": args.configuration,
        "cache_state": "after_warmup" if args.warmup else "uncontrolled_no_warmup",
        "workload": args.workload,
        "fixture_schema": args.fixture_schema, "timeout_seconds": args.timeout,
        "profile_id": getattr(args, "profile_id", None),
        "requested_samples_per_query": args.samples,
        "queries": {name: {"status": "NOT RUN", "samples": []} for name in query_names},
    }
    try:
        oracle, queries = load_oracle(args.oracle, query_names, args.queries)
        receipt["oracle"] = oracle
        with closing(connect()) as conn, conn.cursor() as cur:
            conn.set_session(readonly=True, autocommit=False, isolation_level="READ COMMITTED")
            preflight(cur, args.fixture_schema, oracle["tables"], args.timeout)
            cur.execute("SELECT version(), lakehouse.version(), current_setting('work_mem'), "
                        "current_setting('max_parallel_workers_per_gather'), current_setting('jit')")
            keys = ["postgres", "lakehouse", "work_mem", "max_parallel_workers_per_gather", "jit"]
            receipt["observed_settings"] = dict(zip(keys, cur.fetchone()))
            paired_pullup = tuple(query_names) == TPCDS_PULLUP_SET
            if paired_pullup:
                receipt["foreign_table_statistics"] = collect_pullup_statistics(cur, args.fixture_schema)
                settings = ["lakehouse.cache_enabled", "lakehouse.cache_max_bytes",
                            "lakehouse.read_window_growth", "lakehouse.read_coalescing",
                            "lakehouse.parallel_small_ranges", "lakehouse.transport_pool",
                            "lakehouse.file_open_concurrency", "lakehouse.file_open_server_limit",
                            "lakehouse.plan_rows_mode", "lakehouse.plan_rows_scale",
                            "lakehouse.plan_rows_max", "lakehouse.rowgroup_pruning",
                            "lakehouse.read_profile", "lakehouse.telemetry",
                            "lakehouse.cte_stats_hook", "lakehouse.q4_pivot",
                            "from_collapse_limit", "join_collapse_limit", "plan_cache_mode",
                            "hash_mem_multiplier", "effective_cache_size", "quote_all_identifiers"]
                cur.execute("SELECT name, current_setting(name) FROM pg_settings "
                            "WHERE name = ANY(%s) OR starts_with(name, 'enable_') "
                            "OR starts_with(name, 'geqo')", (settings,))
                receipt["observed_settings"].update(cur.fetchall())
                cur.execute("SELECT to_regprocedure('lakehouse.origin_stats()') IS NOT NULL "
                            "AND to_regprocedure('lakehouse.origin_stats_reset()') IS NOT NULL")
                (capture_origin,) = cur.fetchone()
            for name in query_names:
                record = receipt["queries"][name]
                if paired_pullup:
                    collect_pullup_samples(cur, queries[name], oracle["queries"][name],
                                           args.samples, args.warmup, record,
                                           capture_origin=capture_origin)
                    continue
                record["status"] = "FAIL"
                if args.warmup:
                    record["warmup"] = attempt(cur, queries[name], oracle["queries"][name])
                    if conn.closed:
                        break
                    if record["warmup"]["status"] != "PASS":
                        continue
                for _ in range(args.samples):
                    sample = attempt(cur, queries[name], oracle["queries"][name])
                    record["samples"].append(sample)
                    if sample["status"] != "PASS":
                        break
                record["summary"] = summarize_samples(record["samples"])
                if record["summary"]["matches"] == args.samples:
                    record["status"] = "PASS"
                if conn.closed:
                    break
        if all(q["status"] == "PASS" for q in receipt["queries"].values()):
            receipt["status"] = "PASS"
    except database_error as exc:
        receipt["database_error"] = {"sqlstate": exc.pgcode}
    except (ValueError, TypeError, KeyError, OSError) as exc:
        receipt["validation_error"] = str(exc)
    finally:
        output.write(json.dumps(receipt, indent=2) + "\n")
    return receipt["status"] == "PASS"
