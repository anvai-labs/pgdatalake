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
TPCDS_REUSE_SET = ("query35",)
TPCDS_PULLUP_COLUMNS = {
    "catalog_sales": ("cs_ext_discount_amt", "cs_item_sk", "cs_sold_date_sk"),
    "date_dim": ("d_date", "d_date_sk"),
    "item": ("i_item_sk", "i_manufact_id"),
}
TPCDS_PINNED_SETS = {
    "q1-q3": ("query1", "query2", "query3"),
    "q1-q9-q10": ("query1", "query9", "query10"),
    "q35-pullup": TPCDS_PULLUP_SET,
    "q35-reuse-defaults": TPCDS_REUSE_SET,
}
# The two paired q35 sets read the same query and tables. Each receipt is
# recorded under the workload that names what its arms differ in:
# `lakehouse.agg_pullup`, or the two reader reuse settings (spec 23 §9).
TPCDS_PAIRED_WORKLOADS = {
    "q35-pullup": "shipped_tpcds_q35_pullup",
    "q35-reuse-defaults": "shipped_tpcds_q35_reuse_defaults",
}
# The enabled arm of paired cache probes uses the shipped capacity.
DEFAULT_CACHE_KB = 256 * 1024
BLOCK_CACHE = "lakehouse.cache_max_bytes_kb"
LEGACY_CACHE_SETTINGS = ("lakehouse.cache_enabled", "lakehouse.cache_max_bytes")
RANGE_MEMORY = "lakehouse.range_cache_memory_kb"
RANGE_DISK = "lakehouse.range_cache_disk_kb"
# Both generations expose raw pg_settings values in kB.
LEGACY_KB_NAMES = {
    RANGE_MEMORY: "lakehouse.cross_execution_cache",
    RANGE_DISK: "lakehouse.disk_cache_max_bytes",
    "lakehouse.instance_cache_memory_kb": "lakehouse.instance_cache_memory",
    "lakehouse.memory_total_kb": "lakehouse.memory_total",
}
# The settings beside the planner's that shape a q35 pair's requests.
Q35_SETTINGS = [BLOCK_CACHE,
                "lakehouse.read_window_growth", "lakehouse.read_coalescing",
                "lakehouse.parallel_small_ranges", "lakehouse.transport_pool",
                "lakehouse.file_open_concurrency", "lakehouse.file_open_server_limit",
                "lakehouse.plan_rows_mode", "lakehouse.plan_rows_scale",
                "lakehouse.plan_rows_max", "lakehouse.rowgroup_pruning",
                "lakehouse.read_profile", "lakehouse.telemetry",
                "lakehouse.cte_stats_hook", "lakehouse.cte_pivot",
                "from_collapse_limit", "join_collapse_limit", "plan_cache_mode",
                "hash_mem_multiplier", "effective_cache_size", "quote_all_identifiers"]
# The reuse pair (spec 23 §9): the two settings the defaults changed, set
# explicitly in every arm; the server's own values are never relied on.
REUSE_ARMS = {
    "off": {"lakehouse.reuse_scope": "off", "lakehouse.skip_file_head": "off"},
    "defaults": {"lakehouse.reuse_scope": "statement", "lakehouse.skip_file_head": "on"},
}
REUSE_DIFFER_IN = tuple(REUSE_ARMS["off"])
# Set the same in both arms: the third reuse setting, which the reader-reuse
# smoke's `on` arm pins beside the other two, and the one backend the
# ledgers count in (a parallel worker is a process of its own, spec 23 §4).
REUSE_PINNED = {"lakehouse.reuse_metadata": "off", "max_parallel_workers_per_gather": "0"}
REUSE_SETTINGS = tuple(sorted((*REUSE_DIFFER_IN, "lakehouse.reuse_metadata")))
# The HEAD predicate of each arm over one attempt's origin counters, the
# delta since the backend's reset before the attempt. It is what
# `lakehouse.skip_file_head` does (spec 23 §5) and what the reader-reuse
# smoke asserts on the wire: with the setting on a data file opens without a
# HEAD, with it off each open sends one before its footer's two ranges. Both
# arms read at least one footer by its two ranges: the statement opened a
# data file, and nothing else the ledger counts says so.
HEAD_PREDICATE = {
    "defaults": (("head_gets == 0", lambda origin: origin["head_gets"] == 0),
                 ("range_gets >= 2", lambda origin: origin["range_gets"] >= 2)),
    "off": (("head_gets >= 1", lambda origin: origin["head_gets"] >= 1),
            ("range_gets >= 2", lambda origin: origin["range_gets"] >= 2)),
}
HEAD_PREDICATE_STATEMENT = (
    "lakehouse.skip_file_head: with it on a data file opens without a HEAD, and with it off each open sends "
    "one before its footer's two ranges (spec 23 §5); counted in the backend's lakehouse.origin_stats() "
    "since its reset before the attempt")
# What this server exposes of the two ledgers to the benchmark role: present
# (`to_regprocedure`), and executable. `lakehouse.request_stats()` is revoked
# from PUBLIC (extension 1.31); `lakehouse.origin_stats()` is not.
LEDGER_STATES = """
    SELECT CASE
             WHEN to_regprocedure('lakehouse.origin_stats()') IS NULL
                  OR to_regprocedure('lakehouse.origin_stats_reset()') IS NULL THEN 'absent'
             WHEN has_function_privilege(to_regprocedure('lakehouse.origin_stats()')::oid, 'EXECUTE')
                  AND has_function_privilege(to_regprocedure('lakehouse.origin_stats_reset()')::oid, 'EXECUTE')
                  THEN 'exposed'
             ELSE 'not granted' END,
           CASE
             WHEN to_regprocedure('lakehouse.request_stats()') IS NULL
                  OR to_regprocedure('lakehouse.request_stats_reset()') IS NULL THEN 'absent'
             WHEN has_function_privilege(to_regprocedure('lakehouse.request_stats()')::oid, 'EXECUTE')
                  AND has_function_privilege(to_regprocedure('lakehouse.request_stats_reset()')::oid, 'EXECUTE')
                  THEN 'exposed'
             ELSE 'not granted' END
"""
# The block cache's own counters (spec 15 §6.2): hits, misses and the bytes
# fetched on misses. Remote blocks belong to one open handle. The local
# fixture keys by root. Unbound validated metadata reuse has a separate
# lifetime (spec 15 §6.3). Each attempt's record carries the counters' change
# from just before it to just after its other ledgers, which shows whether
# the attempt was served.
CACHE_STATE = """
    SELECT CASE
             WHEN to_regprocedure('lakehouse.cache_stats()') IS NULL THEN 'absent'
             WHEN has_function_privilege(to_regprocedure('lakehouse.cache_stats()')::oid, 'EXECUTE')
             THEN 'exposed'
             ELSE 'not granted' END
"""
CACHE_STATS = "SELECT hits, misses, fetched_bytes FROM lakehouse.cache_stats()"
WARMUP_TAKEN = "one warmup requested per arm or query, recorded separately if run, excluded from summaries"
SERVER_OPTIONS = {"endpoint", "warehouse", "catalog_prefix", "expected_table_uuid",
                  "storage_root", "s3_endpoint", "s3_region"}


def set_block_cache(cur, capacity_kb):
    """Target registered settings even when a probe compares older builds."""
    cur.execute("SELECT lakehouse.version()")
    cur.execute("SELECT name FROM pg_catalog.pg_settings WHERE name = ANY(%s)",
                ([BLOCK_CACHE, *LEGACY_CACHE_SETTINGS],))
    names = {name for (name,) in cur.fetchall()}
    if BLOCK_CACHE in names:
        settings = [(BLOCK_CACHE, str(capacity_kb))]
    elif names == set(LEGACY_CACHE_SETTINGS):
        switch, cap = LEGACY_CACHE_SETTINGS
        settings = [(cap, str(capacity_kb)), (switch, "on")] if capacity_kb else [(switch, "off")]
    else:
        raise ValueError("installed package lacks registered block cache controls")
    for setting in settings:
        cur.execute("SELECT set_config(%s, %s, false)", setting)
    return dict(settings)


def range_memory_setting(sql):
    """Resolve the registered kB limit once for a preloaded psql fixture."""
    old = LEGACY_KB_NAMES[RANGE_MEMORY]
    registered = sql(f"SELECT name, unit FROM pg_catalog.pg_settings "
                     f"WHERE name IN ('{RANGE_MEMORY}', '{old}')")
    for name in (RANGE_MEMORY, old):
        if registered == f"{name}|kB":
            return name
    raise ValueError("missing or ambiguous range cache memory limit")


def set_range_cache(cur, memory_kb, disk_kb=None):
    """Pin only registered private range limits on either generation."""
    limits = {RANGE_MEMORY: memory_kb}
    if disk_kb is not None:
        limits[RANGE_DISK] = disk_kb
    legacy = {LEGACY_KB_NAMES[k]: v for k, v in limits.items()}
    cur.execute("SELECT lakehouse.version()")
    cur.execute("SELECT name, unit FROM pg_catalog.pg_settings WHERE name = ANY(%s)",
                ([*limits, *legacy],))
    units = dict(cur.fetchall())
    if units.keys() == legacy.keys():
        limits = legacy
    if units != dict.fromkeys(limits, "kB"):
        raise ValueError("missing or ambiguous range cache limits")
    for key, value in limits.items():
        cur.execute("SELECT set_config(%s, %s, false)", (key, str(value)))


def cache_snapshot(cur):
    """The block cache's counters as they stand."""
    cur.execute(CACHE_STATS)
    return cur.fetchone()


def cache_delta(cur, before):
    """What the block cache counted between `before` and now."""
    after = cache_snapshot(cur)
    return {"hits": after[0] - before[0], "misses": after[1] - before[1],
            "fetched_bytes": after[2] - before[2]}


def _encoded_rows(rows):
    """Encode each row once, preserving its decoded scalar types."""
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

    return [row_bytes(row) for row in rows]


def _rows_sha256(lines):
    digest = hashlib.sha256()
    for line in lines:
        digest.update(line + b"\n")
    return digest.hexdigest()


def result_digest(rows):
    """Hash sorted rows with their multiplicities and decoded scalar types."""
    lines = _encoded_rows(rows)
    lines.sort()
    return len(lines), _rows_sha256(lines)


def result_fingerprints(rows):
    """Return count, multiset digest and observed fetch-order digest."""
    lines = _encoded_rows(rows)
    sequence = _rows_sha256(lines)
    lines.sort()
    return len(lines), _rows_sha256(lines), sequence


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
    summarized = complete and n >= 3  # RULES §10: three samples give a median and a range
    return {
        "attempts": len(samples), "matches": n,
        "median_seconds": statistics.median(elapsed) if summarized else None,
        "min_seconds": elapsed[0] if summarized else None,
        "max_seconds": elapsed[-1] if summarized else None,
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


def explain_plan(cur, query, analyze=False):
    """The plan of `query` as EXPLAIN records it, with what an actual run
    shows when `analyze`."""
    options = "ANALYZE, TIMING OFF, " if analyze else ""
    cur.execute(f"EXPLAIN ({options}COSTS, SETTINGS, VERBOSE, FORMAT JSON) " + query)
    (plan,) = cur.fetchone()
    return plan


def plan_without_timing(plan):
    """The plan EXPLAIN recorded, without the planning time. A plain EXPLAIN
    prints none unless SUMMARY is asked for (PostgreSQL 17 and later include
    summary output by default with ANALYZE only); where a server prints it,
    it is a measurement of the run, not a property of the plan."""
    return [{key: value for key, value in plan[0].items() if key != "Planning Time"}]


def first_difference(expected, actual, path=""):
    """Where two JSON documents first differ, as a path; None when they are equal."""
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key in sorted(set(expected) | set(actual)):
            if key not in expected or key not in actual:
                return f"{path}.{key}" if path else key
            found = first_difference(expected[key], actual[key], f"{path}.{key}" if path else key)
            if found is not None:
                return found
        return None
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            return f"{path}: {len(expected)} and {len(actual)} members"
        for index, (left, right) in enumerate(zip(expected, actual)):
            found = first_difference(left, right, f"{path}[{index}]")
            if found is not None:
                return found
        return None
    return None if expected == actual else path


def attempt_label(index):
    """How the record names attempt `index` of its arm: a sample, or the warmup."""
    return f"sample {index + 1}" if index >= 0 else "the warmup"


class PairedSet:
    """A paired qualification set: two arms measured alternately in one
    backend, the first of `arms` going first in the first pair. A subclass
    sets and checks each arm; a hook that returns a reason stops the pair,
    and the record then holds that reason under `failure`."""

    arms = ()
    capture_origin = False
    capture_cache = False

    def order(self, index):
        """The arms of pair `index`: which goes first alternates."""
        return self.arms if index % 2 == 0 else self.arms[::-1]

    def describe(self, record):
        """What the record says of the pair before anything is set."""

    def set_arm(self, cur, mode, record):
        raise NotImplementedError

    def record_plan(self, cur, mode, arm, query, analyze=False):
        raise NotImplementedError

    def before_samples(self, record):
        """What must hold once both plans are recorded, before the first attempt."""
        return None

    def begin(self, cur):
        """The ledgers an attempt is measured against."""
        if self.capture_cache:
            self.cache_before = cache_snapshot(cur)

    def end(self, cur, mode, sample):
        """What the attempt's ledgers show."""
        if self.capture_cache:
            sample["cache"] = cache_delta(cur, self.cache_before)

    def check(self, record, mode, index, sample):
        """Why the attempt stops the pair, or None."""
        return None

    def sample_failed(self, record, mode, index, sample):
        """Why an attempt that did not match the oracle stops the pair."""
        return None

    def finished(self, record):
        """Both arms hold every sample: what the pair concludes from them."""


def collect_paired_samples(cur, query, expected, samples, warmup, record, pair):
    """Collect the samples of a paired qualification set: each arm's plan,
    then the separate warmup if requested and `samples` timed attempts per arm,
    alternately and in one backend, then each arm's analyzed plan. The caller
    holds the preflight transaction. Whatever stops the pair leaves the
    record at FAIL without a summary."""
    record.update(status="FAIL", arms={mode: {"samples": []} for mode in pair.arms},
                  origin_counters="storage_operations" if pair.capture_origin else "unavailable")
    pair.describe(record)
    arms = record["arms"]

    def stop(reason):
        if reason is not None:
            record["failure"] = reason

    for mode, arm in arms.items():
        pair.set_arm(cur, mode, record)
        pair.record_plan(cur, mode, arm, query)
    reason = pair.before_samples(record)
    if reason is not None:
        return stop(reason)

    for index in range(-int(warmup), samples):
        for mode in pair.order(index):
            arm = arms[mode]
            pair.set_arm(cur, mode, record)
            pair.begin(cur)
            sample = attempt(cur, query, expected)
            if index < 0:
                arm["warmup"] = sample
            else:
                arm["samples"].append(sample)
            # Even a mismatched result or a rolled-back timeout consumed I/O.
            # Preserve the primary failure when the transaction is unusable.
            if "cleanup_error" not in sample and not cur.connection.closed:
                pair.end(cur, mode, sample)
            if sample["status"] != "PASS":
                return stop(pair.sample_failed(record, mode, index, sample))
            reason = pair.check(record, mode, index, sample)
            if reason is not None:
                return stop(reason)

    for mode, arm in arms.items():
        pair.set_arm(cur, mode, record)
        pair.record_plan(cur, mode, arm, query, analyze=True)
    for arm in arms.values():
        arm["summary"] = summarize_samples(arm["samples"])
    pair.finished(record)
    record["status"] = "PASS"


def check_q35_pullup(root, mode):
    subplans = [node for node in plan_nodes(root) if node.get("Parent Relationship") == "SubPlan"]
    grouped = [node for node in plan_nodes(root, row_inputs_only=True) if node.get("Group Key")
               and node.get("Partial Mode") != "Partial" and q35_inner_average(node)]
    if mode == "on" and (len(grouped) != 1 or subplans):
        raise ValueError("q35 pullup on: expected the grouped aggregate over both inputs without a SubPlan")
    if mode == "off" and (grouped or len(subplans) != 1 or not q35_inner_average(subplans[0])):
        raise ValueError("q35 pullup off: expected the correlated SubPlan over both inputs")


class PullupPair(PairedSet):
    """The two q35 plans on `lakehouse.agg_pullup`: the correlated SubPlan
    with it off, the grouped aggregate over both inputs with it on."""

    arms = ("off", "on")

    def __init__(self, capture_origin, capture_cache=False):
        self.capture_origin = capture_origin
        self.capture_cache = capture_cache

    def set_arm(self, cur, mode, record):
        cur.execute("SET LOCAL lakehouse.agg_pullup = %s", (mode,))
        cur.execute("SELECT pg_backend_pid(), current_setting('lakehouse.agg_pullup')")
        pid, observed_mode = cur.fetchone()
        if observed_mode != mode or pid != record.setdefault("backend_pid", pid):
            raise ValueError("backend or effective pullup mode changed during q35 qualification")

    def record_plan(self, cur, mode, arm, query, analyze=False):
        arm["analyzed_plan" if analyze else "plan"] = plan = explain_plan(cur, query, analyze)
        root = plan[0]["Plan"]
        check_q35_pullup(root, mode)

    def begin(self, cur):
        super().begin(cur)
        if self.capture_origin:
            cur.execute("SELECT lakehouse.origin_stats_reset()")

    def end(self, cur, mode, sample):
        if self.capture_origin:
            cur.execute("SELECT to_jsonb(s) FROM lakehouse.origin_stats() AS s")
            (sample["origin"],) = cur.fetchone()
        super().end(cur, mode, sample)


class ReusePair(PairedSet):
    """Both reuse settings of spec 23 §9 set off against the defaults, on
    the statement the pullup pair reads. Each attempt is held to what the
    settings do (the HEAD predicate), to the scope ending with its
    statement, and to result parity; the two arms must record one plan."""

    arms = tuple(REUSE_ARMS)

    def __init__(self, capture_origin, capture_requests, capture_cache=False):
        self.capture_origin = capture_origin
        self.capture_requests = capture_requests
        self.capture_cache = capture_cache

    def describe(self, record):
        record.update(
            request_ledger="catalog_requests" if self.capture_requests else "unavailable",
            plans_identical=None,
            head_predicate={
                "statement": HEAD_PREDICATE_STATEMENT,
                "arms": {mode: [text for text, _ in HEAD_PREDICATE[mode]] for mode in self.arms},
                "status": "incomplete" if self.capture_origin else "not checked",
                **({"attempts_checked": dict.fromkeys(self.arms, 0)} if self.capture_origin else {}),
            })

    def set_arm(self, cur, mode, record):
        settings = dict(REUSE_ARMS[mode], **REUSE_PINNED)
        cur.execute("SET LOCAL "
                    + "; SET LOCAL ".join(f"{name} = '{value}'" for name, value in settings.items()) + ";")
        names = list(settings)
        cur.execute("SELECT pg_backend_pid(), "
                    + ", ".join(f"current_setting('{name}')" for name in names))
        pid, *observed = cur.fetchone()
        self.observed = {"backend_pid": pid, "settings": dict(zip(names, observed))}
        if observed != list(settings.values()) or pid != record.setdefault("backend_pid", pid):
            raise ValueError("backend or effective reuse settings changed during q35 qualification: "
                             f"set {settings}, observed {self.observed['settings']}, backend {pid}")

    def record_plan(self, cur, mode, arm, query, analyze=False):
        arm["analyzed_plan" if analyze else "plan"] = explain_plan(cur, query, analyze)

    def before_samples(self, record):
        # No reuse setting is a planner input (spec 23 I2): the value is
        # pushed into the reader by its assign hook and read when a statement
        # starts or a scan is prepared, and none is marked GUC_EXPLAIN, so
        # EXPLAIN (SETTINGS) does not list it either.
        off, defaults = (plan_without_timing(record["arms"][mode]["plan"]) for mode in self.arms)
        record["plans_identical"] = off == defaults
        if not record["plans_identical"]:
            return (f"the two arms' plans differ where no reuse setting reaches (spec 23 I2): "
                    f"{first_difference(off, defaults)}")
        if not self.capture_origin:
            return ("the HEAD predicate cannot be checked: this server does not expose "
                    "lakehouse.origin_stats() and lakehouse.origin_stats_reset() to the benchmark role")
        return None

    def begin(self, cur):
        super().begin(cur)
        cur.execute("SELECT lakehouse.origin_stats_reset()")
        if self.capture_requests:
            cur.execute("SELECT lakehouse.request_stats_reset()")

    def end(self, cur, mode, sample):
        cur.execute("SELECT to_jsonb(s) FROM lakehouse.origin_stats() AS s")
        (sample["origin"],) = cur.fetchone()
        if self.capture_requests:
            cur.execute("SELECT lakehouse.request_stats()")
            (sample["requests"],) = cur.fetchone()
        sample["backend_pid"] = self.observed["backend_pid"]
        sample["settings"] = dict(self.observed["settings"])
        super().end(cur, mode, sample)

    def check(self, record, mode, index, sample):
        where = f"{mode} arm, {attempt_label(index)}"
        if self.capture_requests and sample["requests"]["read_scopes"] != 0:
            return (f"{where}: read_scopes {sample['requests']['read_scopes']} after the statement; "
                    "a scope serves only its statement and ends with it (spec 23 §4)")
        origin = sample["origin"]
        violated = [text for text, holds in HEAD_PREDICATE[mode] if not holds(origin)]
        if violated:
            record["head_predicate"].update(status="FAIL", failed={
                "arm": mode, "sample": index + 1 if index >= 0 else "warmup",
                "origin": origin, "violated": violated})
            return (f"{where}: the HEAD predicate did not hold ({', '.join(violated)}): "
                    + ", ".join(f"{key} {value}" for key, value in origin.items()))
        record["head_predicate"]["attempts_checked"][mode] += 1
        return None

    def sample_failed(self, record, mode, index, sample):
        matched = {arm: sum(s["status"] == "PASS" for s in record["arms"][arm]["samples"])
                   for arm in self.arms}
        seen = ", ".join(f"{arm} {matched[arm]}" for arm in self.arms)
        if len(set(matched.values())) > 1:
            return f"the arms' matched samples differ: {seen}; {mode} arm, {attempt_label(index)}: {sample['status']}"
        return f"{mode} arm, {attempt_label(index)}: {sample['status']}; matched samples {seen}"

    def finished(self, record):
        record["head_predicate"]["status"] = "PASS"


def collect_pullup_samples(cur, query, expected, samples, warmup, record, *, capture_origin,
                           capture_cache=False):
    """Collect paired q35 observations. The caller holds the preflight transaction."""
    collect_paired_samples(cur, query, expected, samples, warmup, record,
                           PullupPair(capture_origin, capture_cache))


def collect_reuse_samples(cur, query, expected, samples, warmup, record, *, capture_origin,
                          capture_requests, capture_cache=False):
    """Collect the paired observations of the reuse defaults: both reuse
    settings set off against them, alternately in one backend. The caller
    holds the preflight transaction."""
    collect_paired_samples(cur, query, expected, samples, warmup, record,
                           ReusePair(capture_origin, capture_requests, capture_cache))


def reuse_pair_record():
    """What the receipt says of the reuse pair before anything runs: the
    settings its arms differ in, and every setting each arm sets."""
    return {
        "differ_in": list(REUSE_DIFFER_IN),
        "arm_settings": {mode: dict(settings, **REUSE_PINNED) for mode, settings in REUSE_ARMS.items()},
    }


def run_pinned(connect, args, query_names, database_error):
    # Reserve a fresh destination even if loading the oracle or connecting fails.
    with Path(args.receipt).open("x") as output:
        return write_receipt(connect, args, query_names, database_error, output)


def write_receipt(connect, args, query_names, database_error, output):
    paired_pullup = args.workload == TPCDS_PAIRED_WORKLOADS["q35-pullup"]
    paired_reuse = args.workload == TPCDS_PAIRED_WORKLOADS["q35-reuse-defaults"]
    receipt = {
        "version": 1, "status": "FAIL", "source_sha": args.source_sha,
        "package_sha256": args.package_sha256, "configuration": args.configuration,
        "warmup": WARMUP_TAKEN if args.warmup else "none",
        "workload": args.workload,
        **(reuse_pair_record() if paired_reuse else {}),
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
            cur.execute(CACHE_STATE)
            (cache_state,) = cur.fetchone()
            receipt["block_cache"] = cache_state
            capture_cache = cache_state == "exposed"
            if paired_pullup or paired_reuse:
                receipt["foreign_table_statistics"] = collect_pullup_statistics(cur, args.fixture_schema)
                settings = [*Q35_SETTINGS, *LEGACY_CACHE_SETTINGS] + (["lakehouse.agg_pullup"] if paired_reuse else [])
                cur.execute("SELECT name, current_setting(name) FROM pg_settings "
                            "WHERE name = ANY(%s) OR starts_with(name, 'enable_') "
                            "OR starts_with(name, 'geqo')", (settings,))
                receipt["observed_settings"].update(cur.fetchall())
            if paired_pullup:
                cur.execute("SELECT to_regprocedure('lakehouse.origin_stats()') IS NOT NULL "
                            "AND to_regprocedure('lakehouse.origin_stats_reset()') IS NOT NULL")
                (capture_origin,) = cur.fetchone()
            elif paired_reuse:
                # A setting the package does not define would take any value
                # as a placeholder and echo it from current_setting.
                cur.execute("SELECT name, setting, source FROM pg_settings "
                            "WHERE name = ANY(%s) ORDER BY name", (list(REUSE_SETTINGS),))
                before = cur.fetchall()
                if {name for name, _, _ in before} != set(REUSE_SETTINGS):
                    raise ValueError("installed package does not expose the reader reuse settings "
                                     f"{list(REUSE_SETTINGS)}")
                receipt["settings_before_any_arm"] = {
                    name: {"setting": setting, "source": source} for name, setting, source in before}
                cur.execute(LEDGER_STATES)
                origin_state, requests_state = cur.fetchone()
                receipt["ledgers"] = {"lakehouse.origin_stats()": origin_state,
                                      "lakehouse.request_stats()": requests_state}
                capture_origin, capture_requests = origin_state == "exposed", requests_state == "exposed"
            for name in query_names:
                record = receipt["queries"][name]
                if paired_pullup:
                    collect_pullup_samples(cur, queries[name], oracle["queries"][name],
                                           args.samples, args.warmup, record,
                                           capture_origin=capture_origin, capture_cache=capture_cache)
                    continue
                if paired_reuse:
                    collect_reuse_samples(cur, queries[name], oracle["queries"][name],
                                          args.samples, args.warmup, record,
                                          capture_origin=capture_origin, capture_requests=capture_requests,
                                          capture_cache=capture_cache)
                    continue
                record["status"] = "FAIL"
                if args.warmup:
                    before = cache_snapshot(cur) if capture_cache else None
                    record["warmup"] = attempt(cur, queries[name], oracle["queries"][name])
                    if capture_cache and not conn.closed and "cleanup_error" not in record["warmup"]:
                        record["warmup"]["cache"] = cache_delta(cur, before)
                    if conn.closed:
                        break
                    if record["warmup"]["status"] != "PASS":
                        continue
                for _ in range(args.samples):
                    before = cache_snapshot(cur) if capture_cache else None
                    sample = attempt(cur, queries[name], oracle["queries"][name])
                    record["samples"].append(sample)
                    if capture_cache and not conn.closed and "cleanup_error" not in sample:
                        sample["cache"] = cache_delta(cur, before)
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
