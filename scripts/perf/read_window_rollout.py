"""Compare OFF, AUTO and budgeted windows on frozen, signed TPC-DS pins.

Requires boto3, psycopg2, psycopg 3 (single-row streaming), and the existing
signed scan fixture dependencies. The server and S3 endpoint are read-only
fixture inputs. The PostgreSQL cluster is disposable.
"""

import argparse
import hashlib
import json
from contextlib import closing
from pathlib import Path
from statistics import median
from threading import Condition
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit

import boto3
import psycopg
import psycopg2
from botocore.config import Config
from botocore.exceptions import BotoCoreError
from budgeted_window_replay import READ_OPERATIONS, ScanOrigins
from pinned_receipt import result_digest, set_block_cache
from psycopg import sql
from signed_scan_fixture import ROOT, admission, catalog, col_type, disable_group_ranges, set_guc

MODES = ("off", "auto", "budgeted")
FIXTURES = ROOT / "specs/lakehouse/modules/fixtures"
RANKING = FIXTURES / "tpcds-join-cardinality/lan-sweep.json"
SQL_DIR = ROOT / "scripts/perf/tpcds/queries99"
REFERENCES = FIXTURES / "tpcds-hotspots/result-audit"
SESSION_SETTINGS = {
    "jit": "off",
    "max_parallel_workers_per_gather": 0,
    "lakehouse.telemetry": "on",
    "lakehouse.telemetry_storage_attempts": "on",
    "lakehouse.read_coalescing": "off",
    "lakehouse.file_open_concurrency": 1,
    "lakehouse.parallel_small_ranges": "off",
    "lakehouse.join_key_pruning": "off",
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def fixture_binding(catalog_url, object_endpoint, region):
    return sha256(
        json.dumps(
            [catalog_url.rstrip("/"), object_endpoint.rstrip("/"), region]
        ).encode()
    )


def fixture_mapping(dsn, server):
    with closing(
        psycopg2.connect(dsn, options="-c default_transaction_read_only=on")
    ) as db, db.cursor() as cur:
        cur.execute(
            """SELECT o.option_name, o.option_value FROM pg_user_mappings m,
            LATERAL pg_options_to_table(m.umoptions) o
            WHERE m.srvname=%s AND m.usename=current_user
            AND o.option_name IN ('s3_access_key', 's3_secret_key')""",
            (server,),
        )
        return dict(cur.fetchall())


def fixture_client(mapping, object_endpoint, region):
    return boto3.client(
        "s3",
        endpoint_url=object_endpoint,
        region_name=region,
        aws_access_key_id=mapping["s3_access_key"],
        aws_secret_access_key=mapping["s3_secret_key"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"total_max_attempts": 1},
            connect_timeout=5,
            read_timeout=15,
        ),
    )


def freeze_queries():
    historical = json.loads(RANKING.read_text())
    rankings = historical["ranked_query_ids"]
    return sorted(set(rankings["seconds"][:20]) | set(rankings["requests"][:20]))


def discover_pins(args):
    settings = catalog(
        args.catalog_url, "/v1/config?warehouse=" + quote(args.warehouse, safe="")
    )
    prefix = (settings.get("defaults", {}) | settings.get("overrides", {}))["prefix"]
    namespace = (
        "/v1/"
        + quote(prefix, safe="")
        + "/namespaces/"
        + quote(args.namespace, safe="")
    )
    entries = catalog(args.catalog_url, namespace + "/tables")
    if entries.get("next-page-token"):
        raise ValueError("qualification requires a complete namespace listing")
    tables = {}
    for entry in entries["identifiers"]:
        name = entry["name"]
        route = namespace + "/tables/" + quote(name, safe="")
        document = catalog(args.catalog_url, route)
        metadata_location = document["metadata-location"]
        if not metadata_location:
            raise ValueError(f"missing metadata location for {name}")
        meta = document["metadata"]
        pin = meta.get("current-snapshot-id")
        if pin in (None, -1):
            continue
        snapshot = next(
            item for item in meta["snapshots"] if item["snapshot-id"] == pin
        )
        schema_id = snapshot.get("schema-id", meta["current-schema-id"])
        schema = next(
            item for item in meta["schemas"] if item["schema-id"] == schema_id
        )
        tables[name] = {
            "uuid": meta["table-uuid"],
            "snapshot_id": str(pin),
            "root": meta["location"],
            "catalog_route": route,
            "metadata_location": metadata_location,
            "fields": [
                [field["name"], field["id"], field["type"]]
                for field in schema["fields"]
            ],
        }
    if not tables:
        raise ValueError("no pinned tables in the qualification namespace")
    return prefix, tables


def fdw_options(values):
    return sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(key), sql.Literal(str(value)))
        for key, value in values.items()
    )


def enroll(cur, args, prefix, tables):
    cur.execute("CREATE EXTENSION lakehouse")
    cur.execute("CREATE SCHEMA bench")
    # Publish only the frozen inputs in the disposable cluster. Routes get
    # replaced by each isolated recorder before issuing any statements.
    for name, item in sorted(tables.items()):
        server = sql.Identifier("signed_" + name)
        cur.execute(
            sql.SQL(
                "CREATE SERVER {} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS ({})"
            ).format(
                server,
                fdw_options(
                    {
                        "endpoint": "http://127.0.0.1:1",
                        "s3_endpoint": "http://127.0.0.1:1",
                        "warehouse": args.warehouse,
                        "catalog_prefix": prefix,
                        "s3_region": args.region,
                        "expected_table_uuid": item["uuid"],
                        "storage_root": item["root"],
                    }
                ),
            )
        )
        cur.execute(
            sql.SQL(
                "CREATE USER MAPPING FOR CURRENT_USER SERVER {} "
                "OPTIONS (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret')"
            ).format(server)
        )
        columns = sql.SQL(", ").join(
            sql.SQL("{} {}").format(sql.Identifier(field), sql.SQL(col_type(kind)))
            for field, _, kind in item["fields"]
        )
        cur.execute(
            sql.SQL("CREATE FOREIGN TABLE {} ({}) SERVER {} OPTIONS ({})").format(
                sql.Identifier("bench", name),
                columns,
                server,
                fdw_options(
                    {
                        "table": f"{args.namespace}.{name}",
                        "snapshot_id": item["snapshot_id"],
                    }
                ),
            )
        )


def oracle(directory, scale, number, digest, tables, fixture_digest=None):
    source = directory / f"{scale}-lakekeeper-q{number}.json"
    if not source.is_file():
        return {"status": "unavailable"}
    reference = json.loads(source.read_text())
    if (reference["scale"], reference["query"]) != (scale, number):
        raise ValueError(f"wrong scale or query in native reference {source.name}")
    answer = reference["arms"].get("native_postgres")
    if answer is None or answer["status"] != "ok":
        return {"status": "native_incomplete"}
    if reference["sql_sha256"] != digest:
        return {"status": "sql_mismatch"}
    source_fixture = reference.get("fixture_binding_sha256")
    if (
        source_fixture is not None
        and fixture_digest is not None
        and source_fixture != fixture_digest
    ):
        return {"status": "binding_mismatch"}
    if not reference["tables"] or any(
        name not in tables
        or tables[name]["uuid"] != binding["uuid"]
        or tables[name]["snapshot_id"] != str(binding["pin"])
        or tables[name]["metadata_location"] != binding.get("metadata_location")
        for name, binding in reference["tables"].items()
    ):
        return {"status": "binding_mismatch"}
    return {
        "status": "matched_binding",
        "rows": answer["rows"],
        "digest": answer["typed_multiset_sha256"],
        "catalog_routes": sorted(
            tables[name]["catalog_route"] for name in reference["tables"]
        ),
    }


def rss_peak_kib(pid):
    status = Path(f"/proc/{pid}/status")
    if status.is_file():
        for line in status.read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    return None


class RolloutOrigins(ScanOrigins):
    """Drain upstream work left by a canceled backend before starting another arm."""

    def __init__(self, client, catalog_url, tables):
        super().__init__(client, catalog_url)
        self.pointers = {}
        for table in tables.values():
            root = urlsplit(table["root"])
            self.roots.append("/" + root.netloc + root.path.rstrip("/") + "/")
            self.pointers[table["catalog_route"]] = table["metadata_location"]
        self.condition = Condition()
        self.active = 0
        self.accepting = True
        self.catalog_failures = 0
        self.catalog_drift = set()
        self.catalog_attested = set()

    def call(self, callback, *args):
        with self.condition:
            if not self.accepting:
                return 503, [], b""
            self.active += 1
        try:
            return callback(*args)
        finally:
            with self.condition:
                self.active -= 1
                self.condition.notify_all()

    def catalog(self, method, path, headers):
        catalog_request = super().catalog

        def forward():
            try:
                status, response_headers, body = catalog_request(method, path, headers)
            except HTTPError as exc:
                with closing(exc):
                    status, response_headers, body = exc.code, [], b""
            except OSError:
                status, response_headers, body = 503, [], b""
            route = urlsplit(path).path
            with self.condition:
                if status != 200:
                    self.catalog_failures += 1
                elif route in self.pointers:
                    try:
                        pointer = json.loads(body)["metadata-location"]
                    except (ValueError, TypeError, KeyError):
                        self.catalog_failures += 1
                        return 502, [], b""
                    if pointer != self.pointers[route]:
                        self.catalog_drift.add(route)
                        return 409, [], b""
                    self.catalog_attested.add(route)
            return status, response_headers, body

        return self.call(forward)

    def object(self, method, path, headers):
        object_request = super().object

        def forward():
            try:
                return object_request(method, path, headers)
            except (BotoCoreError, OSError):
                # A failed body read may have already received bytes upstream.
                with self.counts_lock:
                    self.outcomes["no_complete_response"] += 1
                return 503, [], b""

        return self.call(forward)

    def finish(self):
        with self.condition:
            self.accepting = False
            self.condition.notify_all()
            drained = self.condition.wait_for(lambda: self.active == 0, timeout=25)
            if not drained:
                return {"recorder_drained": False, "pending_callbacks": self.active}
        unaccounted = sum(self.calls.values()) - sum(self.outcomes.values())
        return {
            "recorder_drained": True,
            "api_attempts": dict.fromkeys(READ_OPERATIONS, 0) | dict(self.calls),
            "api_outcomes": dict(self.outcomes),
            "object_body_bytes": sum(self.body_bytes.values()),
            "object_bytes_complete": unaccounted == 0
            and set(self.outcomes).issubset({"200", "206"}),
            "object_attempts_without_outcome": unaccounted,
            "catalog_attempts": self.catalog_attempts,
            "catalog_failed_responses": self.catalog_failures,
            "catalog_attested_routes": sorted(self.catalog_attested),
            "catalog_drifted_routes": sorted(self.catalog_drift),
            "whole_parquet_gets": self.whole_parquet_gets,
            "max_parquet_range_bytes": self.max_parquet_range_bytes,
        }


def collect(cur, statement, timeout, pid):
    set_guc(cur, "statement_timeout", f"{timeout}s")
    cur.execute("SELECT clock_timestamp()")
    event_start = cur.fetchone()[0]
    result = {
        "status": "ok",
        "first_row_seconds": None,
        "rss_before_kib": rss_peak_kib(pid),
    }
    rows = []
    start = monotonic()
    try:
        # Single-row libpq streaming preserves the regular query plan.
        for row in cur.stream(statement):
            if not rows:
                result["first_row_seconds"] = monotonic() - start
            rows.append(row)
    except psycopg.Error as exc:
        result.update(
            status="censored" if exc.sqlstate == "57014" else "error",
            sqlstate=exc.sqlstate,
        )
    result.update(seconds=monotonic() - start, rss_peak_kib=rss_peak_kib(pid))
    result["reader_event"] = None
    if result["status"] == "ok":
        cur.execute(
            "SELECT reader_event FROM lakehouse.query_stats "
            "WHERE captured_at >= %s AND reader_event IS NOT NULL "
            "ORDER BY captured_at DESC LIMIT 1",
            (event_start,),
        )
        event = cur.fetchone()
        if event:
            result["reader_event"] = event[0]
        try:
            result["rows"], result["digest"] = result_digest(rows)
        except (ValueError, TypeError):
            result["status"] = "result_encoding_error"
    return result


def measure(args, connect, admin, client, tables, mode, statement, *, report, explain=False):
    origins = RolloutOrigins(client, args.catalog_url, tables)
    with admission.recorder(
        origins.catalog, record_all_methods=True
    ) as catalog_url, admission.recorder(
        origins.object, record_all_methods=True
    ) as object_url:
        for name in tables:
            admin.execute(
                sql.SQL(
                    "ALTER SERVER {} OPTIONS (SET endpoint {}, SET s3_endpoint {})"
                ).format(
                    sql.Identifier("signed_" + name),
                    sql.Literal(catalog_url),
                    sql.Literal(object_url),
                )
            )
        with connect() as db, db.cursor() as cur:
            cur.execute("SET search_path = pg_catalog, bench")
            group_range_settings = disable_group_ranges(cur)
            for key, value in SESSION_SETTINGS.items():
                set_guc(cur, key, value)
            # The receipt describes all arms. A legacy server disables the
            # cache with a switch and never receives a capacity of zero.
            settings = SESSION_SETTINGS | set_block_cache(cur, 0)
            if report.setdefault("session_settings", settings) != settings:
                raise ValueError("session settings changed between rollout arms")
            set_guc(cur, "lakehouse.read_window_growth", mode)
            if explain:
                set_guc(cur, "statement_timeout", f"{args.timeout}s")
                try:
                    cur.execute("EXPLAIN (FORMAT JSON, COSTS OFF) " + statement)
                    result = {"status": "ok", "plan": cur.fetchone()[0]}
                except psycopg.Error as exc:
                    result = {"status": "error", "sqlstate": exc.sqlstate}
            else:
                result = collect(cur, statement, args.timeout, db.info.backend_pid)
    result["group_range_settings"] = group_range_settings
    result.update(origins.finish())
    if not result["recorder_drained"]:
        result["status"] = "recorder_drain_timeout"
    elif result["catalog_drifted_routes"]:
        result["status"] = "catalog_drift"
    elif result["status"] == "ok":
        attempts = result["api_attempts"]
        outcomes = result["api_outcomes"]
        if (
            sum(outcomes.values()) != sum(attempts.values())
            or set(outcomes) - {"200", "206"}
            or set(attempts) - set(READ_OPERATIONS)
            or attempts["list"]
            or result["whole_parquet_gets"]
            or result["catalog_failed_responses"]
            or (sum(attempts.values()) and not result["catalog_attested_routes"])
        ):
            result["status"] = "unqualified_wire"
    if not explain:
        result["telemetry_wire_status"] = compare_telemetry(result)
    return result


def compare_telemetry(result):
    event = result.get("reader_event")
    if event is None:
        return "unavailable"
    scoped = event.get("storage", {}).get("scoped_s3")
    if (
        not scoped
        or not scoped["intervals_complete"]
        or event["coverage"]["parallel_plan"]
        or result["status"] != "ok"
    ):
        return "incomplete"
    received = {op: counts["http_2xx"] for op, counts in scoped["operations"].items()}
    wire = {"other": 0, **result["api_attempts"]}
    if received == wire and scoped["attempts"] == sum(wire.values()):
        return "matched"
    return "different"


def summarize(runs, pairs, modes=MODES):
    required = {(pair, mode) for pair in range(1, pairs + 1) for mode in modes}
    if (
        {(run["pair"], run["mode"]) for run in runs} != required
        or len(runs) != len(required)
        or any(run["status"] != "ok" for run in runs)
    ):
        return {"status": "incomplete"}
    answers = {(run["rows"], run["digest"]) for run in runs}
    native = {run.get("native_comparison", "unavailable") for run in runs}
    if len(answers) != 1 or ("result_mismatch" in native):
        return {"status": "result_mismatch"}
    summary = {}
    for mode in modes:
        group = [run for run in runs if run["mode"] == mode]
        first_rows = [run["first_row_seconds"] for run in group]
        summary[mode] = {
            "median_seconds": median(run["seconds"] for run in group),
            "median_first_row_seconds": (
                median(first_rows) if all(v is not None for v in first_rows) else None
            ),
            "median_requests": median(
                sum(run["api_attempts"].values()) for run in group
            ),
            "median_requests_by_operation": {
                op: median(run["api_attempts"][op] for run in group)
                for op in READ_OPERATIONS
            },
            "median_body_bytes": median(run["object_body_bytes"] for run in group),
        }
    status = "native_match" if native == {"matched"} else "arm_match"
    if len(modes) == 1:
        status = "single_mode"
    return {
        "status": status,
        "native_comparison": sorted(native),
        "modes": summary,
    }


def planned_catalog_routes(plan, tables):
    if plan["Node Type"] == "Foreign Scan":
        name = plan.get("Relation Name")
        yield tables[name]["catalog_route"] if name in tables else None
    for child in plan.get("Plans", ()):
        yield from planned_catalog_routes(child, tables)


def compare_native(result, reference, planned_routes):
    if result["status"] != "ok":
        return "incomplete_run"
    if reference["status"] != "matched_binding":
        return reference["status"]
    if None in planned_routes:
        return "unresolved_planned_input"
    required = set(result["catalog_attested_routes"]) | planned_routes
    if required - set(reference["catalog_routes"]):
        return "missing_input_binding"
    if (result["rows"], result["digest"]) != (reference["rows"], reference["digest"]):
        return "result_mismatch"
    return "matched"


def run(args, client, report, module):
    with admission.cluster(args.pg_prefix / "bin", module, 4) as pg:
        socket = pg("SHOW unix_socket_directories")

        def connect():
            return psycopg.connect(
                host=socket,
                port=5432,
                dbname="postgres",
                user="postgres",
                autocommit=True,
                options="",
            )

        with connect() as admin_conn, admin_conn.cursor() as admin:
            prefix, tables = discover_pins(args)
            report["tables"] = tables
            enroll(admin, args, prefix, tables)
            for number in report["selected_queries"]:
                raw = (SQL_DIR / f"query{number}.sql").read_bytes()
                statement = raw.decode().strip().rstrip(";")
                digest = sha256(raw)
                reference = oracle(
                    args.native_references,
                    args.scale,
                    number,
                    digest,
                    tables,
                    report["fixture_binding_sha256"],
                )
                record = {"sql_sha256": digest, "reference": reference, "runs": []}
                report["queries"][str(number)] = record
                record["explain"] = measure(
                    args, connect, admin, client, tables, "off", statement, report=report, explain=True
                )
                if not record["explain"]["recorder_drained"]:
                    checkpoint(args.out, report)
                    raise RuntimeError("EXPLAIN recorder did not drain")
                if record["explain"]["status"] == "ok":
                    planned_routes = set(
                        planned_catalog_routes(
                            record["explain"]["plan"][0]["Plan"], tables
                        )
                    )
                    record["planned_catalog_routes"] = sorted(planned_routes - {None})
                    record["planned_inputs_resolved"] = None not in planned_routes
                    for pair in range(args.repetitions):
                        offset = pair % len(args.modes)
                        for mode in args.modes[offset:] + args.modes[:offset]:
                            result = measure(
                                args, connect, admin, client, tables, mode, statement, report=report
                            )
                            result["native_comparison"] = compare_native(
                                result, reference, planned_routes
                            )
                            record["runs"].append(
                                {"pair": pair + 1, "mode": mode, **result}
                            )
                            print(
                                args.scale,
                                f"q{number}",
                                pair + 1,
                                mode,
                                result["status"],
                                f'{result["seconds"]:.2f}s',
                                result.get("api_attempts"),
                                flush=True,
                            )
                            checkpoint(args.out, report)
                            if not result["recorder_drained"]:
                                raise RuntimeError("query recorder did not drain")
                record["summary"] = summarize(
                    record["runs"], args.repetitions, args.modes
                )
                checkpoint(args.out, report)


def checkpoint(path, report):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scale", choices=("sf1", "sf10"))
    parser.add_argument("--catalog-url", required=True)
    parser.add_argument("--object-endpoint", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--mapping-dsn", required=True)
    parser.add_argument("--mapping-server", required=True)
    parser.add_argument("--pg-prefix", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--queries", type=int, nargs="+")
    parser.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    parser.add_argument("--native-references", type=Path, default=REFERENCES)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    if args.repetitions < 1 or args.timeout < 1:
        parser.error("repetitions and timeout must be positive")
    if len(args.modes) != len(set(args.modes)):
        parser.error("select distinct modes")
    if not args.native_references.is_dir():
        parser.error("native reference directory does not exist")
    args.catalog_url = args.catalog_url.rstrip("/")
    args.pg_prefix = args.pg_prefix.resolve()
    ranked = freeze_queries()
    selected = sorted(set(args.queries or ranked))
    if any(not (SQL_DIR / f"query{number}.sql").is_file() for number in selected):
        parser.error("every selected query must name a TPC-DS SQL file")
    module = next(args.pg_prefix.glob("lib/**/postgresql/lakehouse.so"))
    mapping = fixture_mapping(args.mapping_dsn, args.mapping_server)
    client = fixture_client(mapping, args.object_endpoint, args.region)
    report = {
        "version": 1,
        "scale": args.scale,
        "namespace": args.namespace,
        "module_sha256": sha256(module.read_bytes()),
        "fixture_binding_sha256": fixture_binding(
            args.catalog_url, args.object_endpoint, args.region
        ),
        "repetitions": args.repetitions,
        "timeout_seconds": args.timeout,
        "rank_source_sha256": sha256(RANKING.read_bytes()),
        "ranked_queries": ranked,
        "selected_queries": selected,
        "selected_modes": args.modes,
        "full_ranked_cohort": set(ranked).issubset(selected),
        "queries": {},
    }
    run(args, client, report, module)


if __name__ == "__main__":
    main()
