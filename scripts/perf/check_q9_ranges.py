"""Check logical range counts for shipped TPC-DS q9 on a pre-enrolled fork fixture."""

import argparse
import hashlib
import json
import re
import sys
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from pinned_receipt import DEFAULT_CACHE_KB, SERVER_OPTIONS, compare_result, preflight

QUERY = Path(__file__).resolve().with_name("tpcds") / "queries" / "query9.sql"
BANKED_RECEIPT = (Path(__file__).resolve().parents[2] / "specs" / "lakehouse" / "modules"
                  / "fixtures" / "sf1-q9-range-receipt.json")
COLUMN_TYPES = {
    "reason.r_reason_sk": "bigint",
    "store_sales.ss_quantity": "bigint",
    "store_sales.ss_ext_list_price": "numeric(7,2)",
    "store_sales.ss_net_profit": "numeric(7,2)",
}
ARMS = {"baseline": ("off", "off"), "coalescing": ("on", "off"), "growth": ("off", "on")}
CACHE_MODES = {"off": "0", "on": str(DEFAULT_CACHE_KB)}
GATES = {"lakehouse.cache_max_bytes_kb", "lakehouse.read_coalescing", "lakehouse.read_window_growth"}
REQUIRED_GROUP_RANGE_SETTINGS = {
    "lakehouse.parquet_range_gap_bytes": "0",
    "lakehouse.parquet_whole_group_threshold_bps": "10000",
}


def load_oracle(path):
    oracle = json.loads(Path(path).read_text())
    if (set(oracle) != {"version", "dataset", "reference_engine", "tables", "queries"}
            or type(oracle["version"]) is not int or oracle["version"] != 1
            or not all(isinstance(oracle[key], str) and oracle[key].strip()
                       for key in ("dataset", "reference_engine"))
            or set(oracle["queries"]) != {"query9"}
            or set(oracle["tables"]) != {"reason", "store_sales"}):
        raise ValueError("Expected a version 1 oracle for query9, reason and store_sales")
    result = oracle["queries"]["query9"]
    query = QUERY.read_bytes()
    if (set(result) != {"row_count", "sha256", "sql_sha256"}
            or result["sql_sha256"] != hashlib.sha256(query).hexdigest()):
        raise ValueError("query9: oracle SQL differs from the shipped query")
    if (type(result["row_count"]) is not int or result["row_count"] < 0
            or not isinstance(result["sha256"], str) or not re.fullmatch(r"[0-9a-f]{64}", result["sha256"])):
        raise ValueError("query9: expected independent result row count and SHA-256 digest")
    for name, target in oracle["tables"].items():
        if (set(target) != {"table", "snapshot_id", "server"}
                or not isinstance(target["table"], str) or not target["table"].strip()):
            raise ValueError(f"{name}: expected a bound catalog locator")
        pin = target["snapshot_id"]
        if (not isinstance(pin, str) or not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", pin)
                or not -(2**63) <= int(pin) < 2**63):
            raise ValueError(f"{name}: expected a canonical signed 64-bit snapshot ID")
        server = target["server"]
        if (set(server) != SERVER_OPTIONS
                or any(not isinstance(value, str) or (not value and key != "catalog_prefix")
                       for key, value in server.items())
                or str(UUID(server["expected_table_uuid"])) != server["expected_table_uuid"]):
            raise ValueError(f"{name}: expected a canonical bound REST/S3 server")
        for key, schemes in (("endpoint", {"http", "https"}), ("s3_endpoint", {"http", "https"}),
                             ("storage_root", {"s3"})):
            try:
                uri = urlsplit(server[key])
            except ValueError:
                raise ValueError(f"{name}: malformed {key}") from None
            if (uri.scheme not in schemes or not uri.hostname or uri.username is not None
                    or uri.password is not None or uri.query or uri.fragment):
                raise ValueError(f"{name}: expected a credential-free {key}")
    return oracle, query.decode("utf-8")


def verify_column_types(cur, schema):
    cur.execute("""
        SELECT c.relname::text || '.' || a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)
        FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
        WHERE n.nspname = %s AND c.oid = pg_catalog.to_regclass(c.relname::text)
          AND a.attnum > 0 AND NOT a.attisdropped
          AND (c.relname::text || '.' || a.attname::text) = ANY(%s)
    """, (schema, list(COLUMN_TYPES)))
    if dict(cur.fetchall()) != COLUMN_TYPES:
        raise ValueError("q9 fixture must resolve to the enrolled schema with canonical bigint and numeric(7,2) columns")


def run_samples(connect, schema, oracle, query, timeout):
    samples = []
    with closing(connect()) as conn, conn.cursor() as cur:
        conn.set_session(readonly=True, autocommit=False, isolation_level="REPEATABLE READ")
        try:
            preflight(cur, schema, oracle["tables"], timeout)
            cur.execute("SELECT pg_backend_pid(), current_setting('server_version'), lakehouse.version()")
            pid, postgres, lakehouse = cur.fetchone()
            cur.execute("SELECT name FROM pg_catalog.pg_settings WHERE name = ANY(%s)", (sorted(GATES),))
            if {name for (name,) in cur.fetchall()} != GATES:
                raise ValueError("installed package does not expose all three reader settings")
            verify_column_types(cur, schema)
            group_range_settings = {}
            for name, expected in REQUIRED_GROUP_RANGE_SETTINGS.items():
                cur.execute("SELECT current_setting(%s, true)", (name,))
                value, = cur.fetchone()
                if value is not None and value != expected:
                    raise ValueError(f"q9 baseline requires {name}={expected}. Observed {value}. "
                                     "Configure the fixture before connecting.")
                group_range_settings[name] = value
            cur.execute("""
                SET LOCAL work_mem = '4MB';
                SET LOCAL jit = off;
                SET LOCAL max_parallel_workers_per_gather = 0;
                SET LOCAL lakehouse.plan_rows_mode = 'default';
                SET LOCAL lakehouse.rowgroup_pruning = on;
                SET LOCAL lakehouse.transport_pool = off
            """)
            for cache, capacity in CACHE_MODES.items():
                for arm, (coalescing, growth) in ARMS.items():
                    cur.execute("""
                        SELECT set_config('lakehouse.cache_max_bytes_kb', %s, true),
                               set_config('lakehouse.read_coalescing', %s, true),
                               set_config('lakehouse.read_window_growth', %s, true)
                    """, (capacity, coalescing, growth))
                    cur.execute("SELECT lakehouse.origin_stats_reset()")
                    cur.execute(query)
                    result = compare_result(oracle["queries"]["query9"], cur.fetchall())
                    if result["status"] != "PASS":
                        raise ValueError(f"cache {cache} {arm}: independent result digest or row count differs")
                    cur.execute("SELECT range_gets, range_bytes FROM lakehouse.origin_stats()")
                    reads, payload = cur.fetchone()
                    if cache == "off" and (reads <= 0 or payload <= 0):
                        raise ValueError(f"cache off {arm}: expected positive logical range counts and bytes")
                    samples.append({"cache": cache, "arm": arm, "row_count": result["row_count"],
                                    "coalescing": coalescing, "growth": growth, "sha256": result["sha256"],
                                    "range_gets": reads, "range_bytes": payload})
        finally:
            if not conn.closed:
                conn.rollback()
    return {"backend_pid": pid, "postgres": postgres, "lakehouse": lakehouse,
            "group_range_settings": group_range_settings}, samples


def banked_counts(oracle):
    receipt = json.loads(BANKED_RECEIPT.read_text())
    observation = receipt["observation"]
    pins = {name: target["snapshot_id"] for name, target in oracle["tables"].items()}
    uuids = {name: target["server"]["expected_table_uuid"] for name, target in oracle["tables"].items()}
    result = oracle["queries"]["query9"]
    first = receipt["samples"][0]
    if (pins != observation["pins"] or uuids != observation["table_uuids"]
            or result != {"sql_sha256": observation["sql_sha256"],
                          "sha256": first["digest"], "row_count": first["rows"]}):
        raise ValueError("banked SF1 count check requires the recorded pins, table UUIDs, SQL and result digest")
    arms = {flags: arm for arm, flags in ARMS.items()}
    return {(sample["cache"], arms[(sample["coalescing"], sample["growth"])]):
            (sample["logical"]["range_gets"], sample["logical"]["range_bytes"])
            for sample in receipt["samples"]}


def check_counts(samples, *, expected, require_growth):
    counts = {(sample["cache"], sample["arm"]): (sample["range_gets"], sample["range_bytes"])
              for sample in samples}
    if expected is not None:
        for arm, target in expected.items():
            observed = counts[arm]
            if observed != target:
                raise ValueError(f"cache {arm[0]} {arm[1]}: banked logical counts {target}, observed {observed}")
    if require_growth:
        for cache in CACHE_MODES:
            if counts[(cache, "growth")][0] >= counts[(cache, "baseline")][0]:
                raise ValueError(f"cache {cache}: growth must perform fewer logical ranges than baseline")


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Connect using libpq environment settings. The v1 pinned_receipt oracle must cover only "
        "query9, reason and store_sales. Use an independent numeric reference and omit credentials. "
        "The fork must expose lakehouse.origin_stats and lakehouse.origin_stats_reset. "
        "When supported, configure the fixture for gap zero and whole-group threshold 10000."))
    parser.add_argument("--fixture-schema", required=True, help="schema of the pre-enrolled foreign tables")
    parser.add_argument("--oracle", required=True, type=Path, help="q9-only pinned oracle JSON")
    parser.add_argument("--package-sha256", required=True, help="64-digit digest of the package under test")
    parser.add_argument("--configuration", required=True, help="non-secret deployment configuration label")
    parser.add_argument("--timeout", type=int, default=360, help="statement timeout in seconds")
    parser.add_argument("--check-banked-sf1", action="store_true", help="require recorded SF1 range counts and bytes")
    parser.add_argument("--require-growth-reduction", action="store_true", help="require fewer growth reads in both cache modes")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{64}", args.package_sha256) or not args.configuration.strip():
        parser.error("supply a lowercase package SHA-256 and a non-secret configuration label")
    if args.timeout < 1:
        parser.error("timeout must be at least one second")

    import psycopg2

    receipt = {"status": "FAIL", "package_sha256": args.package_sha256, "configuration": args.configuration,
               "fixture_schema": args.fixture_schema, "timeout_seconds": args.timeout,
               "required_group_range_settings": REQUIRED_GROUP_RANGE_SETTINGS,
               "metric": "successful logical origin range reads and payload bytes, including metadata"}
    try:
        oracle, query = load_oracle(args.oracle)
        expected = banked_counts(oracle) if args.check_banked_sf1 else None
        receipt["oracle"] = {"dataset": oracle["dataset"], "reference_engine": oracle["reference_engine"],
                             "query9": oracle["queries"]["query9"],
                             "tables": {name: {"snapshot_id": table["snapshot_id"],
                                               "table_uuid": table["server"]["expected_table_uuid"]}
                                        for name, table in oracle["tables"].items()}}
        receipt["database"], receipt["samples"] = run_samples(
            lambda: psycopg2.connect(""), args.fixture_schema, oracle, query, args.timeout)
        check_counts(receipt["samples"], expected=expected,
                     require_growth=args.require_growth_reduction)
        receipt["status"] = "PASS"
    except psycopg2.Error as error:
        receipt["database_error"] = {"sqlstate": error.pgcode}
    except ValueError as error:
        receipt["validation_error"] = str(error)
    except (OSError, KeyError, TypeError):
        receipt["validation_error"] = "could not read or validate the oracle or recorded receipt"
    json.dump(receipt, sys.stdout, indent=2)
    print()
    return receipt["status"] != "PASS"


if __name__ == "__main__":
    sys.exit(main())
